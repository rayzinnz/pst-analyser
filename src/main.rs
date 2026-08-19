use std::{collections::HashMap, fs, os::windows::fs::MetadataExt, path::Path, sync::{Arc, atomic::{AtomicBool, Ordering}}, thread};

use anyhow::{Result, bail};
use crc_fast::{crc32_iso_hdlc, crc64_nvme};
use helper_lib::{llm::{self, LLMCloudflare, LLMEndpoint, LLMHost}, markdown::html_to_markdown};
use log::*;
extern crate nalgebra as na;
use pst_reader::{self, structs::*};
// use vecstore::{Metadata, VecStore};

mod sql;

#[tokio::main]
async fn main() -> Result<()> {
    helper_lib::setup_logger(LevelFilter::Debug, None, "", "html5ever,hnsw_rs,reqwest");
    let keep_going = Arc::new(AtomicBool::new(true));
    let keep_going_flag = keep_going.clone();
    let _watch_for_quit_handle = thread::spawn(move || {helper_lib::watch_for_quit(keep_going_flag);});

    let db_path = Path::new(sql::DB_PATH_STR);
    let pst_path = Path::new(r"C:\Users\hrag\OutlookData\2025.pst");

    sql::initialise_database(db_path)?;

    let x = get_stored_embeddings(768)?;
    println!("{:?}", x.shape());
    // let x = x.transpose();
    // println!("{:?}", x.shape());
    let y = x.row(x.shape().0-1);
    // let y = x.column(x.shape().1-1);
    println!("{:?}", y.shape());
    let z:Vec<_> = y.iter().copied().collect();
    // println!("{:?}", z);
    let y = na::DVector::from_vec(z);
    let scores = score_embeddings(&y, &x);
    // println!("scores: {:?}\nlen: {}", scores, scores.len());
    let k = 10;
    let mut indexed: Vec<(usize, f32)> = scores.iter().copied().enumerate().collect();
    indexed.sort_unstable_by(|a, b| b.1.total_cmp(&a.1));
    let top_k_indices: Vec<usize> = indexed.iter().take(k).map(|(i, _)| *i).collect();
    println!("top_k_indices: {:?}", top_k_indices);
    //msg from embedding index
    let x = sql::get_msg_from_embedding_idx(db_path, 1, top_k_indices[0])?;
    println!("{:?}", x);

    keep_going.store(false, Ordering::Relaxed);

    if keep_going.load(Ordering::Relaxed) {
        info!("Starting get_msgs");
        let keep_going_flag = keep_going.clone();
        get_msgs(keep_going_flag, pst_path).await?;
    }
	
    if keep_going.load(Ordering::Relaxed) {
        info!("Starting get_markdowns");
        let keep_going_flag = keep_going.clone();
        get_markdowns(keep_going_flag).await?;
    }

    if keep_going.load(Ordering::Relaxed) {
        info!("Starting get_markdown_token_counts");
        let keep_going_flag = keep_going.clone();
        get_markdown_token_counts(keep_going_flag).await?;
    }

    // if keep_going.load(Ordering::Relaxed) {
    //     info!("Starting summarise_long_markdown");
    //     let keep_going_flag = keep_going.clone();
    //     summarise_long_markdown(keep_going_flag).await?;
    // }
    
    if keep_going.load(Ordering::Relaxed) {
        info!("Starting get_embeddings");
        let keep_going_flag = keep_going.clone();
        get_embeddings(keep_going_flag).await?;
    }

    Ok(())
}

async fn get_msgs(keep_going: Arc<AtomicBool>, pst_path:&Path) -> Result<()> {
    let db_path = Path::new(sql::DB_PATH_STR);

    info!("load pst file {}", pst_path.to_string_lossy());
	let mut pst_file = PstFile::new(pst_path)?;
	
    info!("start get_all_message_headers");
    let msghs = pst_file.get_all_message_headers()?;
    let num_msgs = msghs.len();
    info!("end get_all_message_headers");
    let msg_crcs: Vec<i32> = msghs.iter()
        .map(|msgh| crc32_iso_hdlc(format!("{:?} {}", msgh.received_time, msgh.subject).as_bytes()) as i32)
        .collect();
    info!("end calculate {} crcs", num_msgs);

    for (imsg, msgh) in msghs.iter().enumerate() {
        if !keep_going.load(Ordering::Relaxed) {
            break;
        }
        let msg_crc = msg_crcs[imsg];
        if !sql::msg_exists(db_path, msg_crc)? {
            info!("msg {}/{}", imsg+1, num_msgs);
            let msg = &pst_file.get_message(&msgh.node)?;
            // println!("sender_email_address: {}", msg.sender_email_address);
            insert_message(msg_crc, &msg, None)?;
        } else {
            if (imsg+1) % 1000 == 0 || imsg+1==num_msgs {
                info!("msg {}/{}", imsg+1, num_msgs);
            }
        }
    }

    Ok(())
}

async fn get_markdowns(keep_going: Arc<AtomicBool>) -> Result<()> {
    let db_path = Path::new(sql::DB_PATH_STR);

    let sql = sql::sql_get_msgs_without_markdown();

    let msg_crcs = helper_lib::sql::query_to_coltype::<i32>(db_path, &sql)?;
    let num_msgs = msg_crcs.len();

    for (imsg, msg_crc) in msg_crcs.iter().enumerate() {
        if !keep_going.load(Ordering::Relaxed) {
            break;
        }
        info!("  Getting markdown for msg {}/{}", imsg+1, num_msgs);
        let html = sql::get_msg_html(db_path, msg_crc)?;
        let md = html_to_markdown(&html)?;
        sql::add_markdown_to_msg(db_path, msg_crc, md)?
    }

    Ok(())
}

async fn get_markdown_token_counts(keep_going: Arc<AtomicBool>) -> Result<()> {
    let db_path = Path::new(sql::DB_PATH_STR);
    
    let embedding_model = sql::get_llm_model(db_path, "embedding".to_string())?;
    
    // let embedding_endpoint = LLMEndpoint::Cloudflare(LLMCloudflare { 
    //     url: embedding_model.url_base, 
    //     access_client_id: embedding_model.cf_access_client_id, 
    //     access_client_secret: embedding_model.cf_access_client_secret
    // });

    let embedding_endpoint = LLMEndpoint::Local(LLMHost { 
        host: "localhost".to_string(),
        port: 49173
    });

    let sql = sql::sql_get_msgs_without_markdown_tokens(embedding_model.model_rid);
    let msgs = helper_lib::sql::query_to_tuples::<(i32, String)>(db_path, &sql)?;
    let num_msgs = msgs.len();
    for (imsg, row) in msgs.iter().enumerate() {
        if !keep_going.load(Ordering::Relaxed) {
            break;
        }
        let embedding_endpoint = embedding_endpoint.clone();
        info!("  Getting token count for msg {}/{}", imsg+1, num_msgs);
        let msg_crc = row.0;
        let markdown: &String = &row.1;
        // println!("***\n{}\n***", markdown);
        // println!("{}", markdown.len());
        let markdown_short:String;
        if markdown.len() > 500000 {
            markdown_short = markdown.chars().take(500000).collect();
        } else {
            markdown_short = markdown.to_string();
        }
        match llm::get_token_count(embedding_endpoint, &markdown_short).await {
            Ok(token_count) => {
                debug!("markdown_short len: {}, token_count: {}", markdown_short.len(), token_count);
                sql::insert_token_count(db_path, embedding_model.model_rid, msg_crc, token_count)?;
            }
            Err(e) => {
                error!("Error llm::get_token_count. {}", e);
                return Err(e);
            }
        }
        // keep_going.store(false, Ordering::Relaxed);
        // break;
    }

    Ok(())
}

// async fn summarise_long_markdown(keep_going: Arc<AtomicBool>) -> Result<()> {
//     let db_path = Path::new(sql::DB_PATH_STR);
//     let word_target = 1500;

//     let embedding_model = sql::get_llm_model(db_path, "embedding".to_string())?;
    
//     // let cf_access_client_secret = &env::var(&embedding_model.cf_access_client_secret_env).expect(&format!("could not get env var {}", embedding_model.cf_access_client_secret_env));
//     // let embedding_endpoint = LLMEndpoint::Cloudflare(LLMCloudflare { 
//     //     url: embedding_model.url_base, 
//     //     access_client_id: embedding_model.cf_access_client_id, 
//     //     access_client_secret: cf_access_client_secret.to_string()
//     // });
//     let summarising_model = sql::get_llm_model(db_path, "summarise".to_string())?;
//     let summarising_endpoint = LLMEndpoint::Cloudflare(LLMCloudflare { 
//         url: summarising_model.url_base, 
//         access_client_id: summarising_model.cf_access_client_id, 
//         access_client_secret: summarising_model.cf_access_client_secret
//     });

//     let embedding_endpoint = LLMEndpoint::Local(LLMHost { 
//         host: "localhost".to_string(),
//         port: 49173
//     });
//     // let summarising_endpoint = LLMEndpoint::Local(LLMHost { 
//     //     host: "localhost".to_string(),
//     //     port: 49180
//     // });

//     let sql = sql::sql_get_msgs_that_need_summarising(embedding_model.model_rid, embedding_model.max_tokens-2);
//     let msgs = helper_lib::sql::query_to_tuples::<(i32, String, u32)>(db_path, &sql)?;
//     let num_msgs = msgs.len();
//     for (imsg, row) in msgs.iter().enumerate() {
//         if !keep_going.load(Ordering::Relaxed) {
//             break;
//         }
//         let embedding_endpoint = embedding_endpoint.clone();
//         let summarising_endpoint = summarising_endpoint.clone();
//         let msg_crc = row.0;
//         let markdown = &row.1;
//         let token_count = row.2;
//         let markdown_short:String;
//         if markdown.len() > 40000 { //limit summarising from ~20000 tokens to fit in model
//             markdown_short = markdown.chars().take(40000).collect();
//         } else {
//             markdown_short = markdown.to_string();
//         }
//         let short_token_count = llm::get_token_count(embedding_endpoint.clone(), &markdown_short).await?;
//         info!("  Summarise message {} with {} tokens (shortened to {}). {}/{}", msg_crc, token_count, short_token_count, imsg+1, num_msgs);
//         let prompt = &format!("This is not a conversation, no follow-up, no questions. **Summarise the following text to {word_target} words:**\n\n{markdown_short}");
//         match llm::inference_on_text(summarising_endpoint, &prompt).await {
//             Ok(summary) => {
//                 sql::update_msg_summary(db_path, msg_crc, &summary)?;
//                 //get summary token count
//                 let token_count = llm::get_token_count(embedding_endpoint, &summary).await?;
//                 debug!("markdown_summary len: {}, summary token_count: {}", summary.len(), token_count);
//                 sql::update_summary_token_count(db_path, embedding_model.model_rid, msg_crc, token_count)?;
//             }
//             Err(e) => {
//                 error!("Error llm::inference_on_text summarising. {}", e);
//                 return Err(e);
//             }
//         }
//     }

//     Ok(())
// }

async fn get_embeddings(keep_going: Arc<AtomicBool>) -> Result<()> {
    let db_path = Path::new(sql::DB_PATH_STR);

    //let mut vec_db = VecStore::open(sql::VECDB_PATH_STR)?;
    // debug!("VecStore::builder start");
    // let mut vec_db = VecStore::builder(sql::VECDB_PATH_STR).distance(vecstore::Distance::Cosine).build()?;
    // debug!("VecStore::builder end");
    // let vec_metadata:Metadata = Metadata { fields: HashMap::default() };

    let embedding_model = sql::get_llm_model(db_path, "embedding".to_string())?;

    let mut embedding_bin_size = 0;
    if let Ok(metadata) = fs::metadata(sql::VECBIN_PATH_STR) {
        embedding_bin_size = metadata.file_size()
    }
    //should be embedding_model.dimensions * 4 f32 bytes * number of embeddings exactly
    let mut num_embeddings = 0;
    if (embedding_bin_size / 4) % embedding_model.dimensions as u64 == 0 {
        num_embeddings = embedding_bin_size / 4 / embedding_model.dimensions as u64;
    }

    // let cf_access_client_secret = &env::var(&embedding_model.cf_access_client_secret_env).expect(&format!("could not get env var {}", embedding_model.cf_access_client_secret_env));
    // let embedding_endpoint = LLMEndpoint::Cloudflare(LLMCloudflare { 
    //     url: embedding_model.url_base, 
    //     access_client_id: embedding_model.cf_access_client_id, 
    //     access_client_secret: cf_access_client_secret.to_string()
    // });

    let embedding_endpoint = LLMEndpoint::Local(LLMHost { 
        host: "localhost".to_string(),
        port: 49173
    });

    // debug!("sql::get_msgs_that_need_embeddings start");
    let msgs = sql::get_msgs_that_need_embeddings(db_path, embedding_model.model_rid)?;
    // debug!("sql::get_msgs_that_need_embeddings end");
    let num_msgs = msgs.len();
    for (imsg, row) in msgs.iter().enumerate() {
        if !keep_going.load(Ordering::Relaxed) {
            break;
        }
        let msg_crc = row.0;
        let markdown = &row.1;
        let tokens = row.2;
        let char_count = markdown.chars().count() as i64;
        // let overlap = (char_count as f64 * overlap_portion) as i64;
        let overlap = 200 as i64;
        let avg_chars_per_token = char_count as f64 / tokens as f64;
        info!("  Get embeddings {}/{} ({}) tokens: {}, char_len: {}, avg_chars_per_token: {:.2}", imsg+1, num_msgs, msg_crc, tokens, char_count, avg_chars_per_token);
        let est_char_chunk_len = ((embedding_model.max_tokens - 100) as f64 * avg_chars_per_token) as i64;
        let mut from_char: i64 = 0;
        let mut ichunk: u32 = 0;
        loop {
            //pick next amount of chars
            let mut chunk_token_count: u32;
            let mut char_len = est_char_chunk_len;
            let mut chunk: String;
            loop {
                chunk = markdown.chars().skip(from_char as usize).take(char_len as usize).collect::<String>();
                //count tokens of chunk
                chunk_token_count =  llm::get_token_count(embedding_endpoint.clone(), &chunk).await?;
                if chunk_token_count <= embedding_model.max_tokens - 6 {
                    break;
                }
                char_len -= 100;
            }
            //if reasonable amount of tokens, get embeddings
            if ichunk==0 || chunk_token_count > 100 {
                info!("    chunk {}: {}-{} ({}). Tokens: {}", ichunk, from_char, from_char+char_len,char_len, chunk_token_count);
                match llm::get_embeddings_f32(embedding_endpoint.clone(), &chunk).await {
                    Ok(embeddings) => {
                        // println!("{:?}", embeddings);
                        // sql::insert_embeddings(db_path, embedding_model.model_rid, msg_crc, ichunk, &embeddings)?;
                        // vec_db.upsert(format!("{}:{}", msg_crc, ichunk), embeddings, vec_metadata.clone())?;
                        // vec_db.save()?;
                        //use sqlite to store links between embedding binary indicies and msg_crc
                        sql::insert_msg_embeddings(db_path, embedding_model.model_rid, msg_crc, ichunk,num_embeddings)?;
                        //Store as a binary dump
                        //convert f32s to little endian bytes
                        //cast the reference instantly without allocating new memory
                        let bytes: &[u8] = bytemuck::cast_slice(&embeddings);
                        //now dump these bytes at the end of the file store.
                        helper_lib::paths::append_bytes_to_file(sql::VECBIN_PATH_STR, bytes)?;
                        num_embeddings += 1;
                    }
                    Err(e) => {
                        error!("Error llm::get_embeddings.\nDELETE FROM embeddings WHERE msg_crc={};\n {}", msg_crc, e);
                        return Err(e);
                    }
                }
            }
            from_char += char_len;
            if from_char >= char_count {
                break;
            }
            from_char -= overlap;
            if from_char <= 1 {
                break;
            }
            ichunk += 1;
        }
        sql::update_embeddings_done(db_path, msg_crc)?;

    }

    // vec_db.save()?;

    Ok(())
}

fn insert_message(msg_crc:i32, msg:&Message, parent_msg_crc: Option<i32>) -> Result<()> {
    let db_path = Path::new(sql::DB_PATH_STR);

    if !sql::msg_exists(db_path, msg_crc)? {
        info!("  {:?} {}", msg.received_time, msg.subject);
        // println!("{:#?}", msg);
        // if msg.sender_email_address.is_empty() {
        //     bail!("Unexpected empty sender_email_address: {}, {}, {}", msg.sender_name, msg.subject, msg.sender_email_address)
        // }
        let sender_contact_rid = sql::insert_contact(db_path, &msg.sender_name, &msg.sender_email_address, &msg.sender_ex_address)?;
        //insert msg
        sql::insert_msg(
            db_path,
            msg_crc,
            msg.received_time,
            &msg.subject,
            msg.sent_time,
            &msg.conversation,
            sender_contact_rid,
            &msg.text,
            &msg.html,
            parent_msg_crc
        )?;
        //insert contacts
        for rec in &msg.recipients {
            // if rec.email_address.is_empty() {
            //     bail!("Unexpected empty recipient email_address: {}, {}", rec.display_name, msg.subject)
            // }
            let contact_rid = sql::insert_contact(db_path, &rec.display_name, &rec.email_address, &rec.ex_address)?;
            sql::insert_recipient(db_path, msg_crc, contact_rid)?;
        }
        //insert attachments
        for att in &msg.attachments {
            let file_crc:i64 = crc64_nvme(&att.bytes) as i64;
            if !sql::file_exists(db_path, file_crc)? {
                sql::insert_file(db_path, file_crc, &att.filename, &att.mime_tag, &att.bytes)?;
            }
            sql::insert_attachment(db_path, msg_crc, file_crc, &att.content_id)?;
        }
        //insert child msg
        for child_msg in &msg.sub_msgs {
            let child_msg_crc = crc32_iso_hdlc(format!("{:?} {}", child_msg.received_time, child_msg.subject).as_bytes()) as i32;
            insert_message(child_msg_crc, &child_msg, Some(msg_crc))?;
        }
    }

    Ok(())
}

pub fn get_stored_embeddings(embedding_dimensions: usize) -> Result<na::DMatrix<f32>> {
    let vec_bin_path = sql::VECBIN_PATH_STR;
    //get number of embeddings
    let mut embedding_bin_size = 0;
    if let Ok(metadata) = fs::metadata(vec_bin_path) {
        embedding_bin_size = metadata.file_size()
    }
    //should be embedding_embedding_dimensions * 4 f32 bytes * number of embeddings exactly
    let mut num_embeddings = 0;
    if (embedding_bin_size / 4) % embedding_dimensions as u64 == 0 {
        num_embeddings = embedding_bin_size / 4 / embedding_dimensions as u64;
    } else {
        bail!("embedding file not aligned to 4 bytes and {} dimensions (LOF={})", embedding_dimensions, embedding_bin_size)
    }
    //load file into Vec<u8>
    let embeddings = fs::read(vec_bin_path)?;
    //cast to Vec<f32>
    match bytemuck::try_cast_slice::<u8, f32>(&embeddings) {
        Ok(embeddings) => {
            //reshape to 2D, column-major
            let embeddings = na::DMatrix::from_vec(embedding_dimensions, num_embeddings as usize, embeddings.to_vec());
            //transpose so each row is an embedding, instead of each column.
            let embeddings = embeddings.transpose();
            return Ok(embeddings);
        },
        Err(e) => bail!("{}", e)
    }
}

pub fn score_embeddings(query:&na::DVector<f32>, embeddings:&na::DMatrix<f32>) -> Vec<f32> {
	// assume L2-normalized, so cosine similarity = dot product
	let scores = embeddings * query;
	return scores.as_slice().to_vec();
}
