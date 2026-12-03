use super::*;
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    sync::Arc,
};

fn accept(listener: &TcpListener) -> TcpStream {
    let until = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match listener.accept() {
            Ok((socket, _)) => return socket,
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    && std::time::Instant::now() < until =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("HTTPS fixture accept: {e}"),
        }
    }
}

#[test]
fn https_fixture_is_conditional_and_bounded() {
    let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = tcp.local_addr().unwrap();
    assert!(![24270, 24260, 25370, 25360].contains(&addr.port()));
    tcp.set_nonblocking(true).unwrap();
    let url = Url::parse(&format!("https://{addr}/synthetic.ics")).unwrap();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let roots = ureq::tls::RootCerts::new_with_certs(&[
        ureq::tls::Certificate::from_der(cert.der()).to_owned(),
    ]);
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into();
    let tls = Arc::new(
        rustls::ServerConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap(),
    );
    let server = std::thread::spawn(move || {
        for step in 0..4 {
            let socket = accept(&tcp);
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut connection = rustls::StreamOwned::new(
                rustls::ServerConnection::new(tls.clone()).unwrap(),
                socket,
            );
            let mut request = String::new();
            let mut reader = BufReader::new(&mut connection);
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                request.push_str(&line.to_ascii_lowercase());
            }
            let response = match step {
                0 => "200 OK\r\nETag: W/\"v1\"\r\nLast-Modified: Thu, 01 Oct 2026 00:00:00 GMT\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
                1 => {
                    assert!(request.contains("if-none-match: w/\"v1\""));
                    assert!(request.contains("if-modified-since: thu, 01 oct 2026 00:00:00 gmt"));
                    "304 Not Modified\r\nConnection: close\r\n\r\n"
                }
                2 => "200 OK\r\nContent-Length: 1048577\r\nConnection: close\r\n\r\n",
                _ => "302 Found\r\nLocation: https://fixture.invalid/must-not-follow\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            };
            write!(connection, "HTTP/1.1 {response}").unwrap();
            connection.flush().unwrap();
        }
    });
    let tls = ureq::tls::TlsConfig::builder().root_certs(roots).build();
    let client = ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(3)))
        .tls_config(tls)
        .build()
        .new_agent();
    let (body, validators) = get_with_agent(&client, &url, &Validators::default())
        .ok()
        .flatten()
        .unwrap();
    assert_eq!(body, b"OK");
    assert!(matches!(
        get_with_agent(&client, &url, &validators),
        Ok(None)
    ));
    assert!(matches!(
        get_with_agent(&client, &url, &validators),
        Err(Failure {
            category: Category::Limit,
            ..
        })
    ));
    assert!(matches!(
        get_with_agent(&client, &url, &validators),
        Err(Failure {
            category: Category::Http,
            http_status: Some(302)
        })
    ));
    server.join().unwrap();
}

#[test]
fn rejects_private_destinations_and_non_https_urls() {
    for url in [
        "http://outlook.example/a",
        "https://localhost/a",
        "https://127.0.0.1/a",
        "https://169.254.169.254/a",
        "https://[::ffff:c0a8:204]/ics",
        "https://someone@outlook.example/a",
        "https://outlook.example/a#secret",
    ] {
        assert!(validate_url(url).is_none());
    }
    assert!(
        validate_url("https://outlook.example/calendar/synthetic.ics?access=fixture").is_some()
    );
}
