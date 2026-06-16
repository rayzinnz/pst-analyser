use std::{env, path::{Path, PathBuf}, sync::{Arc, atomic::{AtomicBool, Ordering}}, thread};

use anyhow::{Result, bail};
use crc_fast::{crc32_iso_hdlc, crc64_nvme};
use helper_lib::markdown::html_to_markdown;
use log::*;
use pst_reader::{self, structs::*};

mod sql;

#[tokio::main]
async fn main() -> Result<()> {
    helper_lib::setup_logger(LevelFilter::Debug, None, "", "html5ever");
    let keep_going = Arc::new(AtomicBool::new(true));
    let keep_going_flag = keep_going.clone();
    let _watch_for_quit_handle = thread::spawn(move || {helper_lib::watch_for_quit(keep_going_flag);});

    let db_path = Path::new(sql::DB_PATH_STR);
    let pst_path = Path::new(r"C:\Users\hrag\OutlookData\2025.pst");

    sql::initialise_database(db_path)?;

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

