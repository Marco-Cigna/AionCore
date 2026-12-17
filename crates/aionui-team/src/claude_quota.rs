//! Local desktop only. Verified against cswap.exe status --json (schema v1).
//! Never read credential files, persist identities, or log CLI output.
use std::time::Duration;

use aionui_runtime::{Builder, resolve_command_path};
use serde_json::Value;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Account {
    pub number: u32,
    pub exhausted: bool,
    pub usage_verified: bool,
}

pub(crate) enum Scope<'a> {
    Team,
    Workers,
    Direct(&'a str),
}

#[derive(Default, serde::Serialize)]
pub(crate) struct RecoveryReport {
    pub cleared: Vec<String>,
    pub retained: std::collections::BTreeMap<String, &'static str>,
}

fn parse(bytes: &[u8]) -> Option<Account> {
    let status: Value = serde_json::from_slice(bytes).ok()?;
    let active = &status["active"];
    if status["schemaVersion"] != 1 || active["managed"] != true || active["disabled"] == true {
        return None;
    }
    let number = u32::try_from(active["number"].as_u64()?).ok()?;
    let usage = &active["usage"];
    // lastGoodUsage can predate the switch. When live usage is unavailable
    // only a confirmed account change permits the user's own turn as a probe.
    let exhausted = ["fiveHour", "sevenDay", "spend"]
        .iter()
        .map(|key| &usage[*key])
        .chain(usage["scoped"].as_array().into_iter().flatten())
        .any(|window| window["pct"].as_f64().is_some_and(|pct| pct >= 100.0));
    let usage_verified = active["usageStatus"] == "ok"
        && ["fiveHour", "sevenDay"]
            .iter()
            .all(|key| usage[*key]["pct"].is_number());
    (number > 0).then_some(Account {
        number,
        exhausted,
        usage_verified,
    })
}

pub(crate) async fn current() -> Option<Account> {
    let path = resolve_command_path("cswap").or_else(|| resolve_command_path("claude-swap"))?;
    let mut cmd = Builder::clean_cli(path);
    cmd.arg("status").arg("--json");
    let output = tokio::time::timeout(Duration::from_secs(4), cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    parse(&output.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_is_scoped_to_the_active_managed_account() {
        let mut data = serde_json::json!({"schemaVersion":1,"active":{
            "number":2,"managed":true,"usageStatus":"ok",
            "usage":{"fiveHour":{"pct":12},"sevenDay":{"pct":31}}
        }});
        let read = |v: &Value| parse(v.to_string().as_bytes());
        assert_eq!(
            read(&data),
            Some(Account {
                number: 2,
                usage_verified: true,
                exhausted: false
            })
        );
        for key in ["fiveHour", "sevenDay", "spend"] {
            data["active"]["usage"][key] = serde_json::json!({"pct":100});
            assert!(read(&data).unwrap().exhausted);
            data["active"]["usage"][key] = Value::Null;
        }
        data["active"]["usage"]["scoped"] = serde_json::json!([{"pct":100}]);
        assert!(read(&data).unwrap().exhausted);
        data["active"]["usage"] = Value::Null;
        data["active"]["usageStatus"] = "relogin_required".into();
        data["active"]["lastGoodUsage"] = serde_json::json!({"fiveHour":{"pct":100}});
        assert!(!read(&data).unwrap().exhausted);
        assert!(!read(&data).unwrap().usage_verified);
        data["active"]["managed"] = false.into();
        assert_eq!(read(&data), None);
        data["active"]["managed"] = true.into();
        data["schemaVersion"] = 2.into();
        assert_eq!(read(&data), None);
        assert_eq!(parse(b"invalid"), None);
    }

    #[tokio::test]
    #[ignore = "requires the desktop's managed claude-swap installation"]
    async fn live_status_recognizes_managed_account() {
        assert!(current().await.is_some());
    }
}
