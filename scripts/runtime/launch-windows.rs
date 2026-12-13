// Launch the verified private Node runtime from any working directory.
use std::{
    env, io,
    process::{exit, Command},
};

#[link(name = "kernel32")]
unsafe extern "system" {
    fn SetConsoleCtrlHandler(handler: Option<extern "system" fn(u32) -> i32>, add: i32) -> i32;
}

extern "system" fn wait_for_node(event: u32) -> i32 {
    // Windows delivers Ctrl-C and Ctrl-Break to Node in the same console.
    i32::from(event <= 1)
}

fn launch() -> io::Result<i32> {
    let executable = env::current_exe()?;
    let root = executable
        .parent()
        .and_then(|bin| bin.parent())
        .ok_or_else(|| io::Error::other("The Conductor launcher has no product directory"))?;
    let status = Command::new(root.join("node/bin/node.exe"))
        .arg(root.join("launch.mjs"))
        .args(env::args_os().skip(1))
        .status()?;
    Ok(status.code().unwrap_or(1))
}

fn main() {
    unsafe {
        SetConsoleCtrlHandler(Some(wait_for_node), 1);
    }
    match launch() {
        Ok(code) => exit(code),
        Err(error) => {
            eprintln!("Conductor could not start: {error}");
            exit(1);
        }
    }
}
