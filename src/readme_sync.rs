//! Keeps README claims about the public client API aligned with the code.

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    fn crate_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
    }

    fn public_client_methods(client_src: &str) -> Vec<String> {
        let mut methods = Vec::new();
        for line in client_src.lines() {
            let trimmed = line.trim_start();
            let Some(rest) = trimmed.strip_prefix("pub async fn ") else {
                continue;
            };
            let name = rest
                .split(|c: char| c == '(' || c.is_whitespace())
                .next()
                .unwrap_or("");
            if !name.is_empty() {
                methods.push(name.to_string());
            }
        }
        methods
    }

    #[test]
    fn readme_documents_shipped_writers_and_does_not_scope_them_out() {
        let root = crate_root();
        let readme = std::fs::read_to_string(root.join("README.md")).expect("README.md");
        let client = std::fs::read_to_string(root.join("src/client.rs")).expect("src/client.rs");
        let methods = public_client_methods(&client);

        assert!(
            methods.iter().any(|m| m == "append_writer"),
            "expected append_writer in the public client API"
        );
        assert!(
            methods.iter().any(|m| m == "write_at"),
            "expected write_at in the public client API"
        );

        let client_api = readme
            .split_once("## Client API")
            .map(|(_, rest)| rest.split("## ").next().unwrap_or(rest))
            .expect("README should have a Client API section");

        for method in ["append_writer", "write_at"] {
            assert!(
                client_api.contains(method),
                "README Client API must document `{method}` because it is a public method on Client \
(added in #37). Leaving it out lets the Not-in-scope list drift and claim the feature is missing."
            );
        }

        assert!(
            !readme.contains("append or random in-place writes"),
            "README must not list append/range writes as out of scope; those APIs shipped in #37. \
Document them under Client API instead."
        );
    }
}
