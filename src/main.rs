use std::{env, path::{Path, PathBuf}, sync::{Arc, atomic::{AtomicBool, Ordering}}, thread};

use anyhow::{Result, bail};
use log::*;
use pst_reader::{*, structs::*};

mod sql;

fn main() -> Result<()> {
    helper_lib::setup_logger(LevelFilter::Debug, None, "", "html5ever");
    let keep_going = Arc::new(AtomicBool::new(true));
    let keep_going_flag = keep_going.clone();
    let _watch_for_quit_handle = thread::spawn(move || {helper_lib::watch_for_quit(keep_going_flag);});

    let db_path = Path::new(sql::DB_PATH_STR);
    let pst_path = Path::new(r"C:\Users\hrag\OutlookData\2025.pst");

    //sql::initialise_database(db_path)?;

	let mut pst_file = PstFile::new(pst_path)?;
	
    info!("start get_all_message_headers");
    let msghs = pst_file.get_all_message_headers()?;
    info!("end get_all_message_headers");
	
	Ok(())
}