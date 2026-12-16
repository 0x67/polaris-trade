use super::RedactedUrl;

#[test]
fn keeps_scheme_host_port_and_path_only() {
    let cases = [
        ("wss://h/p?token=SECRET", "wss://h/p"),
        ("wss://u:SECRET@h:8443/p", "wss://h:8443/p"),
        ("ws://h/p#SECRET", "ws://h/p"),
        ("wss://[::1]:9/p?k=SECRET", "wss://[::1]:9/p"),
        ("wss://h?k=SECRET", "wss://h/"),
        ("not a url SECRET", "<unparsable url>"),
        ("SECRET/feed", "<unparsable url>"),
    ];
    for (url, shown) in cases {
        assert_eq!(RedactedUrl(url).to_string(), shown, "{url}");
    }
}
