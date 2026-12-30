//! Best-effort diagnostic for launchd jobs serving interactive requests.

#[cfg(target_os = "macos")]
pub(super) async fn warn_if_clamped() {
    use std::process::Stdio;
    use std::time::Duration;

    let pid = std::process::id();
    let mut command = tokio::process::Command::new("/usr/bin/taskinfo");
    command
        .arg(pid.to_string())
        .env_clear()
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let result = tokio::time::timeout(Duration::from_secs(1), command.output()).await;
    let clamp = match &result {
        Ok(Ok(output)) if output.status.success() => [&output.stdout, &output.stderr]
            .into_iter()
            .filter_map(|stream| std::str::from_utf8(stream).ok())
            .find_map(requested_clamp),
        _ => None,
    };
    match clamp {
        Some(
            clamp @ ("THREAD_QOS_UTILITY" | "THREAD_QOS_BACKGROUND" | "THREAD_QOS_MAINTENANCE"),
        ) => {
            tracing::warn!(
                pid,
                clamp,
                "macOS QoS clamp can delay requests. Set launchd ProcessType to Interactive and verify with sudo taskinfo {pid}"
            );
        }
        None => tracing::info!(
            pid,
            "Could not identify macOS QoS clamp. Verify with sudo taskinfo {pid}"
        ),
        _ => {}
    }
}

// Thread activity can include utility work even when the process is unrestricted.
fn requested_clamp(report: &str) -> Option<&str> {
    report.lines().find_map(|line| {
        let mut fields = line
            .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .filter(|word| !word.is_empty());
        if fields.by_ref().take(3).eq(["req", "qos", "clamp"]) {
            fields.find(|word| word.starts_with("THREAD_QOS_"))
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_requested_clamp_only() {
        let report = "thread qos THREAD_QOS_BACKGROUND\n  req qos clamp THREAD_QOS_UTILITY\n";
        assert_eq!(requested_clamp(report), Some("THREAD_QOS_UTILITY"));
        assert_eq!(
            requested_clamp("req qos clamp: 0 (THREAD_QOS_UNSPECIFIED)"),
            Some("THREAD_QOS_UNSPECIFIED")
        );
        assert_eq!(requested_clamp("effective qos THREAD_QOS_UTILITY"), None);
        assert_eq!(requested_clamp("freq qos clamp THREAD_QOS_UTILITY"), None);
        assert_eq!(
            requested_clamp("req qos clamp: unknown\nTHREAD_QOS_UTILITY"),
            None
        );
    }
}
