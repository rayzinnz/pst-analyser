use std::path::Path;

use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use helper_lib::{db, db_format_arg, sql::*};
// use msg_reader::{MsgContents,MsgRecipient,MsgAttachment};

#[allow(dead_code)]
pub struct LMMModel {
	pub model_rid: i64,
	pub model_type: String,
	pub max_tokens: u32,
	pub dimensions: u32,
	pub url_base: String,
	pub cf_access_client_id: Option<String>,
	pub cf_access_client_secret: Option<String>,
}

//TODO move to config.toml
pub const DB_PATH_STR:&str = r"C:\Users\hrag\dbs\pst-analyser.db";
// pub const VECDB_PATH_STR:&str = r"C:\Users\hrag\dbs\pst-analyser-vec.db";
// pub const DB_FILES_PATH_STR:&str = r"C:\Users\hrag\dbs\pst-analyser.db";
pub const VECBIN_PATH_STR:&str = r"C:\Users\hrag\dbs\pst-analyser-vec.bin";

pub fn initialise_database(db_path:&Path) -> Result<()> {
	//include external string
	let sql: &'static str = include_str!("../resources/db_initialise.sqlite");
	Ok(execute_batch(db_path, sql)?)
}

pub fn msg_exists(db_path:&Path, msg_crc: i32) -> Result<bool> {
	let sql = format!("SELECT 1 FROM msgs WHERE msg_crc = {}", msg_crc);
	Ok(query_to_i64(db_path, &sql)?.is_some())
}

pub fn insert_contact(db_path:&Path, name:&str, email:&str, ex_email:&str) -> Result<i64> {
	let sql:String;
	sql = db!(r#"SELECT contact_rid,email,ex_email FROM contacts c WHERE (c.email = {} OR c.ex_email = {})"#, email.to_string(), ex_email.to_string());
	if let Some(row) = query_single_row_to_tuple::<(i64,String,String)>(db_path, &sql)? {
		let contact_rid = row.0;
		let email2 = row.1;
		let ex_email2 = row.2;
		if email2==email && ex_email2==ex_email {
			return Ok(contact_rid);
		}
		if email2.is_empty() && !email.is_empty() {
			let sql = db!("UPDATE contacts SET email = {} WHERE contact_rid = {}", email.to_string(), contact_rid);
			execute_batch(db_path, &sql)?;
		}
		if ex_email2.is_empty() && !ex_email.is_empty() {
			let sql = db!("UPDATE contacts SET ex_email = {} WHERE contact_rid = {}", ex_email.to_string(), contact_rid);
			execute_batch(db_path, &sql)?;
		}
		return Ok(contact_rid);
	};
	// if let Some(contact_rid) = query_to_i64(db_path, &sql)? {
	// 	return Ok(contact_rid);
	// };
	let sql = db!(
		r#"INSERT INTO contacts (name,email,ex_email) VALUES ({},{},{})"#,
		name.to_string(),
		email.to_string(),
		ex_email.to_string(),
	);
	Ok(execute_return_last_rowid(db_path, &sql)?)
}

pub fn insert_msg(
	db_path: &Path,
	msg_crc: i32,
	received_time: DateTime<Utc>,
	subject: &str,
	sent_time: Option<DateTime<Utc>>,
	conversation: &str,
	sender_contact_rid: i64,
	text: &str,
	html: &str,
	parent_msg_crc: Option<i32>
) -> Result<()> {

	let msg_crc = dbfmt_t(&msg_crc);
	let received_time = dbfmt_t(&received_time);
	let subject = dbfmt_t(&subject.to_string());
	let sent_time = dbfmt(sent_time);
	let conversation = dbfmt_t(&conversation.to_string());
	let sender_contact_rid = dbfmt_t(&sender_contact_rid);
	let text = dbfmt_t(&text.to_string());
	let html = dbfmt_t(&html.to_string());
	let parent_msg_crc = dbfmt(parent_msg_crc);

	let sql = format!(
		r#"INSERT INTO msgs
(
	msg_crc
	,received_time
	,subject
	,sent_time
	,conversation
	,sender_contact_rid
	,text
	,html
	,parent_msg_crc
) VALUES
(
	{msg_crc}
	,{received_time}
	,{subject}
	,{sent_time}
	,{conversation}
	,{sender_contact_rid}
	,{text}
	,{html}
	,{parent_msg_crc}
)"#
	);
	Ok(execute_batch(db_path, &sql)?)
}

pub fn insert_recipient(db_path: &Path, msg_crc:i32, contact_rid:i64) -> Result<()> {
	let sql = format!("INSERT INTO recipients (msg_crc,contact_rid) VALUES ({msg_crc},{contact_rid})");
	execute_batch(db_path, &sql)?;
	Ok(())
}

pub fn file_exists(db_path:&Path, file_crc: i64) -> Result<bool> {
	let sql = format!("SELECT 1 FROM files WHERE file_crc = {}", file_crc);
	Ok(query_to_i64(db_path, &sql)?.is_some())
}

pub fn insert_file(
	db_path: &Path,
	file_crc: i64,
	filename: &str,
	mimetype: &str,
	filedata: &Vec<u8>,
) -> Result<()> {

	let file_crc = dbfmt_t(&file_crc);
	let filename = dbfmt_t(&filename.to_string());
	let mimetype = dbfmt_t(&mimetype.to_string());
	let filedata = dbfmt_t_comp(filedata);

	let sql = format!(
		r#"INSERT INTO files
(
	file_crc
	,filename
	,mimetype
	,filedata
) VALUES
(
	{file_crc}
	,{filename}
	,{mimetype}
	,{filedata}
)"#
	);
	Ok(execute_batch(db_path, &sql)?)
}

pub fn get_file_description(db_path:&Path, file_crc: i64) -> Result<Option<String>> {
	let sql = db!("SELECT description FROM files WHERE file_crc = {}", file_crc);
	match query_single_row_to_tuple::<(Option<String>,)>(db_path, &sql)? {
		Some(rtn) => Ok(rtn.0),
		None => Ok(None)
	}
}

pub fn save_description(db_path:&Path, file_crc: i64, description: String) -> Result<()> {
	let sql = db!("UPDATE files SET description={} WHERE file_crc={}", description, file_crc);
	Ok(execute_batch(db_path, &sql)?)
}

pub fn insert_attachment(db_path: &Path, msg_crc:i32, file_crc:i64, content_id: &str) -> Result<()> {
	let content_id = dbfmt_t(&content_id.to_string());
	let sql = format!("INSERT INTO attachments (msg_crc,file_crc,content_id) VALUES ({msg_crc},{file_crc},{content_id})");
	execute_batch(db_path, &sql)?;
	Ok(())
}

pub fn sql_get_msgs_without_markdown() -> String {
	String::from(r#"SELECT m.msg_crc FROM msgs m WHERE m.md IS NULL AND m.html IS NOT NULL AND m.parent_msg_crc IS NULL"#)
}

pub fn get_msg_html(db_path: &Path, msg_crc:&i32) -> Result<String> {
	let sql = format!("SELECT m.html FROM msgs m WHERE m.msg_crc = {}", msg_crc);
	Ok(query_to_string(db_path, &sql)?.unwrap_or_default())
}

// pub fn get_msgcontents_by_crc(db_path:&Path, msg_crc: &i32) -> Result<MsgContents> {
	
// 	//sub_msgs
// 	let mut sub_msgs: Vec<MsgContents> = Vec::new();
// 	let sql = format!("SELECT msg_crc FROM msgs WHERE parent_msg_crc = {}", msg_crc);
// 	let sub_msg_crcs = helper_lib::sql::query_to_coltype::<i32>(db_path, &sql)?;
// 	for sub_msg_crc in sub_msg_crcs {
// 		let sub_msg = get_msgcontents_by_crc(db_path, &sub_msg_crc)?;
// 		sub_msgs.push(sub_msg);
// 	}

// 	//recipients
// 	let mut msgrecipients: Vec<MsgRecipient> = Vec::new();
// 	let sql = format!(r#"SELECT c.name, c.email
// FROM recipients r
// 	JOIN contacts c ON c.contact_rid=r.contact_rid
// WHERE r.msg_crc={}
// 	"#, msg_crc);
// 	let recipients = helper_lib::sql::query_to_tuples::<(String, String)>(db_path, &sql)?;
// 	for rec in recipients {
// 		let recipient = MsgRecipient {display_name: rec.0, email_address: String::new(), smtp_address: rec.1};
// 		msgrecipients.push(recipient);
// 	}

// 	//attachments
// 	let mut msgattachments: Vec<MsgAttachment> = Vec::new();
// 	let sql = format!(r#"SELECT a.content_id,f.filename,f.mimetype,f.filedata
// FROM attachments a
// 	JOIN files f ON f.file_crc=a.file_crc
// WHERE a.msg_crc={}
// 	"#, msg_crc);
// 	let attachments = helper_lib::sql::query_to_tuples_with_decompression::<(String, String, String, Vec<u8>)>(db_path, &sql)?;
// 	for att in attachments {
// 		let msgatt = MsgAttachment {
// 			content_id:att.0,
// 			filename:att.1.clone(),
// 			long_filename:att.1.clone(),
// 			display_name:att.1,
// 			mimetype:att.2,
// 			data:att.3,
// 		};
// 		msgattachments.push(msgatt);
// 	}

// 	//main body
// 	let sql = format!(r#"
// SELECT
// 	datetime(received_date) AS received_date
// 	,subject
// 	,datetime(sent_time) AS sent_time
// 	,normalized_subject
// 	,conversation_topic
// 	,c.name
// 	,c.email
// 	,text
// 	,html
// FROM msgs m
// 	JOIN contacts c ON c.contact_rid=m.sender_contact_rid
// WHERE msg_crc = {}
// "#, msg_crc);
// 	let msgop = helper_lib::sql::query_single_row_to_tuple::<(
// 		DateTime<Utc>,
// 		String,
// 		Option<DateTime<Utc>>,
// 		String,
// 		String,
// 		String,
// 		String,
// 		String,
// 		String
// 	)>(db_path, &sql)?;
// 	match msgop {
// 		Some(msg) => {
// 			let msgcontents = MsgContents {
// 				sent_time: msg.2,
// 				received_time: msg.0,
// 				subject: msg.1,
// 				normalized_subject: msg.3,
// 				conversation_topic: msg.4,
// 				conversation_index: Vec::new(),
// 				sender_name: msg.5,
// 				sender_email_address: String::new(),
// 				sender_smtp_address: msg.6,
// 				received_by_name: String::new(),
// 				received_by_email_address: String::new(),
// 				received_by_smtp_address: String::new(),
// 				display_bcc: String::new(),
// 				display_cc: String::new(),
// 				display_to: String::new(),
// 				transport_message_headers: String::new(),
// 				text: msg.7,
// 				html: msg.8,
// 				attachments: msgattachments,
// 				sub_msgs: sub_msgs,
// 				recipients: msgrecipients,
// 			};

// 			Ok(msgcontents)

// 		}
// 		None => {
// 			bail!("No match found in db for msg_crc = {}", msg_crc)
// 		}
// 	}
// }

pub fn add_markdown_to_msg(db_path:&Path, msg_crc:&i32, markdown:String) -> Result<()> {
	let msg_crc = dbfmt_t(msg_crc);
	let markdown = dbfmt(Some(markdown));
	let sql = format!("UPDATE msgs SET md = {markdown} WHERE msg_crc={msg_crc}");

	Ok(execute_batch(db_path, &sql)?)
}

pub fn get_llm_model(db_path:&Path, model_type:String) -> Result<LMMModel> {
	let model_type_param = dbfmt_t(&model_type);
	
	let sql = format!(r#"
SELECT
	model_rid
	,max_tokens
	,dimensions
	,url_base
	,cf_access_client_id
	,cf_access_client_secret_env
FROM models
WHERE is_active=1
	AND model_type = {model_type_param}
"#);

	let rowop = query_single_row_to_tuple::<(i64, u32, u32, String, Option<String>, Option<String>)>(db_path, &sql)?;
	match rowop {
		Some(row) => {
			Ok(LMMModel {
				model_rid: row.0,
				model_type: model_type,
				max_tokens: row.1,
				dimensions: row.2,
				url_base: row.3,
				cf_access_client_id: row.4,
				cf_access_client_secret: row.5,
			})
		}
		None => bail!("No rows returned in get_llm_model. model_type = {model_type_param}")
	}
}

pub fn sql_get_msgs_without_markdown_tokens(model_rid:i64) -> String {
	format!(r#"
SELECT m.msg_crc,m.md
FROM msgs m
WHERE m.md IS NOT NULL
	AND NOT exists
		(
			SELECT 1
			FROM token_counts tc
			WHERE tc.model_rid={model_rid}
				AND tc.msg_crc=m.msg_crc
		)
"#)
}

pub fn insert_token_count(db_path:&Path, model_rid:i64,msg_crc:i32,token_count:u32) -> Result<()> {
	let sql = format!(r#"
INSERT INTO token_counts (model_rid,msg_crc,full_count)
VALUES ({model_rid},{msg_crc},{token_count})
"#);
	Ok(execute_batch(db_path, &sql)?)
}

// pub fn update_summary_token_count(db_path:&Path, model_rid:i64,msg_crc:i32,token_count:u32) -> Result<()> {
// 	let sql = format!(r#"
// UPDATE token_counts
// SET summary_count={token_count}
// WHERE model_rid={model_rid} AND msg_crc={msg_crc}
// "#);
// 	Ok(execute_batch(db_path, &sql)?)
// }

// pub fn sql_get_msgs_that_need_summarising(model_rid:i64, token_limit:u32) -> String {
// 	format!(r#"
// SELECT m.msg_crc,m.md,tk.full_count
// FROM msgs m
// 	JOIN 
// 		(
// 			SELECT tc.msg_crc,tc.full_count
// 			FROM token_counts tc
// 			WHERE tc.model_rid={model_rid}
// 				AND tc.full_count > {token_limit}
// 		) AS tk ON tk.msg_crc=m.msg_crc
// WHERE m.md IS NOT NULL
// 	AND m.md_summary IS NULL
// "#)
// }

// pub fn update_msg_summary(
// 	db_path: &Path,
// 	msg_crc: i32,
// 	md_summary: &str,
// ) -> Result<()> {

// 	let msg_crc = dbfmt_t(&msg_crc);
// 	let md_summary = dbfmt_t(&md_summary.to_string());

// 	let sql = format!(
// 		r#"
// UPDATE msgs
// SET md_summary = {md_summary}
// WHERE msg_crc = {msg_crc}
// "#
// 	);
// 	Ok(execute_batch(db_path, &sql)?)
// }

pub fn get_msgs_that_need_embeddings(db_path: &Path, model_rid:i64) -> Result<Vec<(i32, String, u32)>> {
	let sql = format!(r#"
SELECT m.msg_crc,m.md,tc.full_count
FROM msgs m
	JOIN token_counts tc
		ON tc.msg_crc=m.msg_crc
		AND tc.model_rid={model_rid}
WHERE m.md IS NOT NULL
	AND m.embeddings_done IS NULL
"#);
	// --does not have embeddings for this model
	// AND NOT EXISTS
	// 	(
	// 		SELECT 1
	// 		FROM embeddings e
	// 		WHERE e.model_rid={model_rid}
	// 			AND e.msg_crc=m.msg_crc
	// 	)
	Ok(helper_lib::sql::query_to_tuples::<(i32, String, u32)>(db_path, &sql)?)
}

// pub fn insert_embeddings(db_path:&Path, model_rid:i64,msg_crc:i32,chunk:u32,embeddings:&[f64]) -> Result<()> {
// 	let mut sql:String = String::from("BEGIN TRANSACTION;\n\n");

// 	for (i, v) in embeddings.iter().enumerate() {
// 		let insert = format!("INSERT INTO embeddings (model_rid,msg_crc,chunk,i,v) values ({model_rid},{msg_crc},{chunk},{i},{v});\n");
// 		sql.push_str(&insert);
// 	}

// 	sql.push_str("COMMIT;\n");

// 	Ok(execute_batch(db_path, &sql)?)
// }

pub fn insert_msg_embeddings(db_path:&Path, model_rid:i64,msg_crc:i32,chunk:u32,idx:u64) -> Result<()> {
	let sql = db!(r#"
INSERT INTO msg_embeddings (model_rid,msg_crc,chunk,idx)
SELECT {}, {}, {}, {}
"#, model_rid, msg_crc, chunk, idx);

	Ok(execute_batch(db_path, &sql)?)
}

pub fn update_embeddings_done(
	db_path: &Path,
	msg_crc: i32
) -> Result<()> {

	let msg_crc = dbfmt_t(&msg_crc);

	let sql = format!(
		r#"
UPDATE msgs
SET embeddings_done = 1
WHERE msg_crc = {msg_crc}
"#
	);
	Ok(execute_batch(db_path, &sql)?)
}

pub fn get_msg_from_embedding_idx(db_path: &Path, model_rid:i64, embedding_idx:usize) -> Result<Vec<(i32, String)>> {
	let sql = format!(r#"
SELECT m.msg_crc,m.md
FROM msg_embeddings me
	JOIN msgs m
		ON m.msg_crc=me.msg_crc
WHERE me.idx={embedding_idx}
	AND me.model_rid={model_rid}
"#);
	Ok(helper_lib::sql::query_to_tuples::<(i32, String)>(db_path, &sql)?)
}
