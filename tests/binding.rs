use http::{HeaderMap, HeaderName, HeaderValue};
use pointsman::binding::{parse, Event, Mode};
use pointsman::record::Record;

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        headers.append(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_bytes(value.as_bytes()).unwrap(),
        );
    }
    headers
}

const BINARY: [(&str, &str); 4] = [
    ("ce-specversion", "1.0"),
    ("ce-id", "1"),
    ("ce-source", "/shop"),
    ("ce-type", "order.created"),
];

const STRUCTURED: (&str, &str) = ("content-type", "application/cloudevents+json");

fn binary(extra: &[(&str, &str)]) -> Result<Event, String> {
    parse(&headers(&[&BINARY[..], extra].concat()), b"{}".to_vec())
}

fn structured(json: &str) -> Result<Event, String> {
    parse(&headers(&[STRUCTURED]), json.as_bytes().to_vec())
}

const MINIMAL: &str = r#""specversion":"1.0","id":"1","source":"/shop","type":"order.created""#;

#[test]
fn binary_mode_takes_attributes_from_headers_and_keeps_the_body() {
    let body = b"\x00not json".to_vec();
    let request = [
        &BINARY[..],
        &[
            ("content-type", "application/octet-stream"),
            ("ce-region", "eu"),
            ("x-other", "no"),
        ],
    ]
    .concat();
    let event = parse(&headers(&request), body.clone()).unwrap();
    assert_eq!(event.mode, Mode::Binary);
    assert_eq!(event.body, body);
    let attributes = event.attributes;
    assert_eq!(attributes.get("type"), Some("order.created"));
    assert_eq!(attributes.get("region"), Some("eu"));
    assert_eq!(
        attributes.get("datacontenttype"),
        Some("application/octet-stream")
    );
    assert_eq!(attributes.get("x-other"), None);
    assert_eq!(attributes.all().len(), 6);
}

#[test]
fn binary_header_values_are_unquoted_and_percent_decoded() {
    let event = binary(&[
        ("ce-subject", "Euro%20%E2%82%AC%20100%25"),
        ("ce-note", r#""a \"b\" c""#),
    ])
    .unwrap();
    assert_eq!(event.attributes.get("subject"), Some("Euro € 100%"));
    assert_eq!(event.attributes.get("note"), Some(r#"a "b" c"#));
}

#[test]
fn bad_binary_requests_are_refused() {
    for (extra, about) in [
        (("ce-id", "2"), "ce-id"),
        (("ce-datacontenttype", "text/plain"), "datacontenttype"),
        (("ce-bad_name", "x"), "ce-bad_name"),
        (("ce-data", "x"), "ce-data"),
        (("ce-subject", "%FF"), "ce-subject"),
        (("ce-subject", "caf\u{e9}"), "ce-subject"),
    ] {
        let problem = binary(&[extra]).unwrap_err();
        assert!(problem.contains(about), "{extra:?}: {problem}");
    }
    let problem = parse(&headers(&BINARY[..3]), vec![]).unwrap_err();
    assert!(problem.contains("type"), "{problem}");
    assert!(parse(&headers(&[]), b"hello".to_vec()).is_err());
}

#[test]
fn structured_mode_reads_attributes_and_keeps_the_event_as_received() {
    let json = format!(
        r#"{{ {MINIMAL}, "priority": 7, "urgent": true, "subject": null, "data": {{ "type": "inner", "deep": [1.5] }} }}"#
    );
    let event = structured(&json).unwrap();
    assert_eq!(event.mode, Mode::Structured);
    assert_eq!(event.body, json.as_bytes());
    let attributes = event.attributes;
    assert_eq!(attributes.get("type"), Some("order.created"));
    assert_eq!(attributes.get("priority"), Some("7"));
    assert_eq!(attributes.get("urgent"), Some("true"));
    assert_eq!(attributes.get("subject"), None);
    assert_eq!(attributes.get("data"), None);
}

#[test]
fn structured_mode_accepts_parameters_and_any_case_in_the_content_type() {
    let request = headers(&[(
        "content-type",
        "Application/CloudEvents+JSON; charset=utf-8",
    )]);
    let json = format!("{{{MINIMAL},\"data_base64\":\"AAEC\"}}");
    assert_eq!(
        parse(&request, json.into_bytes()).unwrap().mode,
        Mode::Structured
    );
}

#[test]
fn bad_structured_events_are_refused() {
    for (json, about) in [
        ("not json".to_string(), "JSON"),
        ("[]".to_string(), "object"),
        (format!("{{{MINIMAL},\"type\":\"other\"}}"), "type"),
        (format!("{{{MINIMAL},\"Region\":\"eu\"}}"), "Region"),
        (format!("{{{MINIMAL},\"tags\":[1]}}"), "tags"),
        (format!("{{{MINIMAL},\"ratio\":1.5}}"), "ratio"),
        (
            format!("{{{MINIMAL},\"data\":1,\"data_base64\":\"AA==\"}}"),
            "data_base64",
        ),
        (
            r#"{"specversion":"1.0","id":"1","source":"/s"}"#.to_string(),
            "type",
        ),
    ] {
        let problem = structured(&json).unwrap_err();
        assert!(problem.contains(about), "{json}: {problem}");
    }
}

#[test]
fn other_cloudevents_formats_are_refused() {
    for content_type in [
        "application/cloudevents-batch+json",
        "application/cloudevents+protobuf",
    ] {
        let problem =
            parse(&headers(&[("content-type", content_type)]), b"[]".to_vec()).unwrap_err();
        assert!(problem.contains("JSON"), "{problem}");
    }
}

#[test]
fn a_stored_record_reads_back_as_written() {
    let record = Record {
        to: vec!["billing".into(), "audit".into()],
        mode: Mode::Structured,
        attributes: [("type".into(), "order.created".into())].into(),
        body: vec![0, 1, 2, b'{'],
        trace: [("traceparent".into(), "00-a-b-01".into())].into(),
    };
    assert_eq!(Record::decode(&record.encode()).unwrap(), record);
    let empty = Record {
        mode: Mode::Binary,
        body: vec![],
        ..record
    };
    assert_eq!(Record::decode(&empty.encode()).unwrap(), empty);
}

#[test]
fn a_record_that_cannot_be_read_is_an_error() {
    let good = Record {
        to: vec![],
        mode: Mode::Binary,
        attributes: Default::default(),
        body: vec![],
        trace: Default::default(),
    }
    .encode();
    let mut newer = good.clone();
    newer[0] = 9;
    assert!(Record::decode(&newer).unwrap_err().contains("version"));
    for length in 0..good.len() {
        assert!(Record::decode(&good[..length]).is_err(), "{length} bytes");
    }
}
