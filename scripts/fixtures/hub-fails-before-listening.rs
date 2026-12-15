// Hosted acceptance fixture; never installed or packaged.
use std::io::BufRead;

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("--managed-package-info") => {
            println!(r#"{{"product":"open-agent-bridge","protocol":2,"schema":2,"arch":"{}","version":"2.1.0"}}"#,
                std::env::consts::ARCH);
        }
        Some("--managed-launch") => {
            let mut reservation = String::new();
            std::io::stdin().lock().read_line(&mut reservation).unwrap();
            assert_eq!(reservation.trim().len(), 36);
            std::process::exit(51);
        }
        _ => std::process::exit(52),
    }
}
