//! Project normalized team tool records to a small, non-sensitive set of
//! activity codes. Never put raw commands, arguments or outputs in live state.
use serde_json::Value;

fn executable(word: &str) -> &str {
    let token = word.trim_matches(['\'', '"']).rsplit(['/', '\\']).next().unwrap_or("");
    token
        .strip_suffix(".exe")
        .or_else(|| token.strip_suffix(".bat"))
        .unwrap_or(token)
}

fn result_path(path: &str) -> bool {
    let lower = path.trim_matches(['\'', '"']).to_ascii_lowercase();
    lower.ends_with(".log") || lower.ends_with("result.md") || lower.ends_with(".trx")
}

pub(super) fn command_kind(command: &str) -> &'static str {
    let lower = command
        .get(..command.len().min(8192))
        .unwrap_or("")
        .to_ascii_lowercase();
    let mut kind = "command";
    for segment in lower.split([';', '|', '&', '\n', '\r']) {
        let mut words = segment.split_whitespace();
        let mut first = executable(words.next().unwrap_or(""));
        if matches!(first, "powershell" | "pwsh" | "cmd" | "bash" | "sh") {
            if !words.any(|w| matches!(w, "-command" | "-c" | "-lc" | "/c")) {
                continue;
            }
            first = executable(words.next().unwrap_or(""));
        }
        let args = words.map(|s| s.trim_matches(['\'', '"'])).collect::<Vec<_>>();
        let sub = args.first().copied().unwrap_or("");
        if matches!(first, "gradle" | "gradlew") {
            let tasks = args
                .iter()
                .filter(|a| !a.starts_with('-'))
                .map(|a| a.rsplit(':').next().unwrap_or(""));
            for task in tasks {
                if matches!(
                    task,
                    "runclient"
                        | "runserver"
                        | "rungametest"
                        | "runclientgametest"
                        | "rungametestserver"
                        | "runservergametest"
                ) {
                    return "minecraft";
                }
                if task == "build" || task.starts_with("compile") || task == "assemble" {
                    kind = "compile";
                }
            }
        } else if matches!(first, "java" | "javaw")
            && args
                .iter()
                .any(|a| matches!(*a, "net.minecraft.client.main.main" | "net.minecraft.server.main"))
        {
            return "minecraft";
        } else if matches!(
            first,
            "javac" | "rustc" | "tsc" | "make" | "gcc" | "g++" | "clang" | "msbuild"
        ) || matches!(
            (first, sub),
            ("cargo", "build" | "check")
                | ("dotnet" | "go" | "yarn" | "bun" | "pnpm", "build")
                | ("mvn", "compile" | "package")
        ) || matches!(first, "npm" | "pnpm" | "bun" | "yarn") && args.starts_with(&["run", "build"])
        {
            kind = "compile";
        } else if matches!(
            first,
            "set-content"
                | "add-content"
                | "out-file"
                | "apply_patch"
                | "new-item"
                | "copy-item"
                | "move-item"
                | "touch"
        ) {
            kind = "edit";
        } else if matches!(first, "git") && matches!(sub, "diff" | "show" | "status" | "log") {
            kind = "review";
        } else if matches!(
            first,
            "get-content"
                | "cat"
                | "type"
                | "tail"
                | "head"
                | "less"
                | "gc"
                | "rg"
                | "grep"
                | "select-string"
                | "get-childitem"
                | "ls"
                | "find"
                | "findstr"
        ) && !matches!(kind, "compile" | "edit")
        {
            if args.iter().any(|a| result_path(a)) {
                kind = "review";
            } else if kind != "review"
                && matches!(
                    first,
                    "rg" | "grep" | "select-string" | "get-childitem" | "ls" | "find" | "findstr"
                )
            {
                kind = "search";
            } else if kind == "command" {
                kind = "read";
            }
        }
    }
    kind
}

pub(super) fn tool_kind(data: &str) -> Option<(&'static str, bool)> {
    let meta: Value = serde_json::from_str(data).ok()?;
    let field = |i: usize| meta.get(i).and_then(Value::as_str).unwrap_or_default();
    let name = field(0).to_ascii_lowercase();
    let name = name.split_whitespace().next().unwrap_or("");
    let tool = if field(2).is_empty() {
        name.rsplit("__").next().unwrap_or("")
    } else {
        field(2)
    };
    let kind = match tool {
        "team_send_message" | "team_read_messages" | "team_broadcast" => "message",
        "team_run_check" => "check",
        "team_task_create" | "team_task_update" | "team_task_list" | "team_members" | "update_steps" => "plan",
        "filechange"
        | "edit"
        | "write"
        | "multiedit"
        | "edit_file"
        | "write_file"
        | "apply_patch"
        | "replace_file_content"
        | "multi_replace_file_content" => "edit",
        "read" | "read_file" | "view_file" if result_path(field(4)) || result_path(field(5)) => "review",
        "read" | "read_file" | "view_file" => "read",
        "grep" | "glob" | "grep_search" | "find_by_name" | "list_dir" | "search" => "search",
        "websearch" | "web_search" | "search_web" | "webfetch" | "web_fetch" | "read_url_content" => "web",
        _ if field(1) == "fileChange" => "edit",
        _ if field(1) == "webSearch" => "web",
        _ if !field(3).is_empty()
            && (field(1) == "commandExecution"
                || matches!(name, "run" | "run_command" | "bash" | "shell" | "execute_command")) =>
        {
            command_kind(field(3))
        }
        _ => return None,
    };
    Some((kind, matches!(field(6), "completed" | "error" | "canceled" | "failed")))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn labels_normalized_records_without_returning_arguments() {
        for (record, expected) in [
            (r#"["fileChange","fileChange",null,null,null,null,"running"]"#, "edit"),
            (
                r#"["run_command",null,null,"Select-String needle file",null,null,"running"]"#,
                "search",
            ),
            (
                r#"["Run hidden","commandExecution",null,"powershell.exe -Command \"Get-Content build.log\"",null,null,"completed"]"#,
                "review",
            ),
            (r#"["Read file",null,null,null,"source.rs",null,"running"]"#, "read"),
            (
                r#"["mcpToolCall","mcpToolCall","team_send_message",null,null,null,"running"]"#,
                "message",
            ),
        ] {
            assert_eq!(tool_kind(record), Some((expected, record.contains("completed"))));
        }
        assert_eq!(tool_kind("not JSON"), None);
        assert_eq!(tool_kind(r#"["unknown"]"#), None);
    }
    #[test]
    fn command_labels_require_execution_evidence() {
        assert_eq!(command_kind(r".\gradlew.bat :client:runClientGameTest"), "minecraft");
        assert_eq!(command_kind("gradlew compileJava compileClientJava"), "compile");
        assert_eq!(command_kind("rg 'runClient' build.gradle"), "search");
        assert_eq!(command_kind("echo gradlew runClient"), "command");
        assert_eq!(command_kind("git diff"), "review");
        assert_eq!(command_kind("Set-Content file.txt data"), "edit");
    }
}
