use super::coordinator_url;

#[test]
fn resolves_coordinator_port_with_url_port_taking_precedence() {
    for (host, port, secure, expected) in [
        ("localhost", None, false, "http://localhost:8080/"),
        ("localhost", Some(8443), true, "https://localhost:8443/"),
        (
            "http://localhost",
            Some(5432),
            false,
            "http://localhost:5432/",
        ),
        (
            "https://localhost/trino/",
            Some(8443),
            false,
            "https://localhost:8443/trino/",
        ),
        (
            "https://localhost:9443",
            Some(8443),
            false,
            "https://localhost:9443/",
        ),
        (
            "https://localhost:443",
            Some(8443),
            false,
            "https://localhost/",
        ),
        (
            "http://localhost:80",
            Some(5432),
            false,
            "http://localhost/",
        ),
        ("https://localhost", None, false, "https://localhost/"),
        ("https://[::1]", Some(8443), false, "https://[::1]:8443/"),
        ("https://[::1]:443", Some(8443), false, "https://[::1]/"),
    ] {
        assert_eq!(
            coordinator_url(host, port, secure).unwrap().as_str(),
            expected,
            "{host}"
        );
    }
}
