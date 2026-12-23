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

#[test]
fn keeps_a_path_prefix_as_a_directory_with_or_without_a_trailing_slash() {
    for (host, port, expected) in [
        ("http://localhost:8080", None, "http://localhost:8080/"),
        ("http://localhost:8080/", None, "http://localhost:8080/"),
        (
            "http://localhost:8080/trino",
            None,
            "http://localhost:8080/trino/",
        ),
        (
            "http://localhost:8080/trino/",
            None,
            "http://localhost:8080/trino/",
        ),
        ("https://localhost/a/b", None, "https://localhost/a/b/"),
        (
            "https://localhost/trino",
            Some(8443),
            "https://localhost:8443/trino/",
        ),
        (
            "https://localhost:9443/trino",
            Some(8443),
            "https://localhost:9443/trino/",
        ),
    ] {
        assert_eq!(
            coordinator_url(host, port, false).unwrap().as_str(),
            expected,
            "{host}"
        );
    }
}

#[test]
fn appends_the_statement_endpoint_to_the_path_prefix() {
    for host in [
        "http://localhost:8080/trino",
        "http://localhost:8080/trino/",
    ] {
        let endpoint = coordinator_url(host, None, false).unwrap();
        assert_eq!(
            endpoint.join("v1/statement").unwrap().path(),
            "/trino/v1/statement",
            "{host}"
        );
    }
}

#[test]
fn bare_and_bracketed_ipv6_hosts_resolve_to_the_same_endpoint() {
    for (host, port, secure, expected) in [
        ("::1", Some(8080), false, "http://[::1]:8080/"),
        ("[::1]", Some(8080), false, "http://[::1]:8080/"),
        ("::1", None, false, "http://[::1]:8080/"),
        ("::1", Some(8443), true, "https://[::1]:8443/"),
        (
            "2001:db8::10",
            Some(9000),
            false,
            "http://[2001:db8::10]:9000/",
        ),
        ("http://[::1]:9090", Some(8080), false, "http://[::1]:9090/"),
        ("127.0.0.1", Some(8080), false, "http://127.0.0.1:8080/"),
        (
            "trino.example.com",
            Some(8080),
            false,
            "http://trino.example.com:8080/",
        ),
    ] {
        assert_eq!(
            coordinator_url(host, port, secure).unwrap().as_str(),
            expected,
            "{host}"
        );
    }
}
