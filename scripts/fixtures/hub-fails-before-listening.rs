// Hosted acceptance fixture; never installed or packaged.
use std::io::BufRead;

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("--managed-package-info") => {
            let schema = if cfg!(qa_incompatible_schema) { 3 } else { 2 };
            println!(r#"{{"product":"open-agent-bridge","protocol":2,"schema":{},"arch":"{}","version":"2.1.0"}}"#,
                schema, std::env::consts::ARCH);
        }
        Some("--managed-launch") => {
            let mut reservation = String::new();
            std::io::stdin().lock().read_line(&mut reservation).unwrap();
            assert_eq!(reservation.trim().len(), 36);
            if cfg!(qa_incompatible_schema) {
                let root = std::path::PathBuf::from(std::env::var_os("AGENT_BRIDGE_STATE_DIR").unwrap());
                std::fs::write(root.join("incompatible-launched.qa"), b"unexpected").unwrap();
            }
            if cfg!(qa_interrupted_coordinator) {
                let root = std::path::PathBuf::from(std::env::var_os("AGENT_BRIDGE_STATE_DIR").unwrap());
                let staged = root.join("reserved-candidate.tmp");
                std::fs::write(&staged, format!("{}\n{}\n", reservation.trim(), std::process::id())).unwrap();
                std::fs::rename(staged, root.join("reserved-candidate.qa")).unwrap();
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(12);
                while std::time::Instant::now() < deadline && !root.join("reserved-candidate-exit.qa").exists() {
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
                if !root.join("reserved-candidate-exit.qa").exists() {
                    std::process::exit(53);
                }
            }
            std::process::exit(51);
        }
        _ => std::process::exit(52),
    }
}
