use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use nodenative_config::{Interpolation, Kind, Value, duration, load, parse_json, parse_yaml, scalar};
use serde::Deserialize;

fn yaml(text: &str) -> Value {
    parse_yaml(text, "a.yaml").unwrap()
}

#[test]
fn scalars() {
    let cases = [
        ("", Kind::Null),
        ("~", Kind::Null),
        ("true", Kind::Bool(true)),
        ("no", Kind::String("no".into())),
        ("off", Kind::String("off".into())),
        ("42", Kind::Int(42)),
        ("-7", Kind::Int(-7)),
        ("+7", Kind::Int(7)),
        ("0x1F", Kind::Int(31)),
        ("0o17", Kind::Int(15)),
        ("0x", Kind::String("0x".into())),
        ("-9223372036854775808", Kind::Int(i64::MIN)),
        ("1.5", Kind::Float(1.5)),
        ("1e3", Kind::Float(1000.0)),
        (".5", Kind::Float(0.5)),
        ("-.inf", Kind::Float(f64::NEG_INFINITY)),
        ("inf", Kind::String("inf".into())),
        ("nan", Kind::String("nan".into())),
        ("1.2.3", Kind::String("1.2.3".into())),
        ("1-2", Kind::String("1-2".into())),
        ("e5", Kind::String("e5".into())),
        ("100ms", Kind::String("100ms".into())),
    ];
    for (text, kind) in cases {
        assert_eq!(scalar(text).unwrap(), kind, "{text}");
    }
    assert!(scalar("9223372036854775808").is_err(), "out of range");
}

const YAML: &str = r#"
nodes:
  - name: "42"        # quoted: a text
    depth: 42
  - &base { name: b, tags: [x, 1] }
  - *base
"#;

const JSON: &str = r#"{
  // the same
  "nodes": [
    { "name": "42", "depth": 42 }, /* and */
    { "name": "b", "tags": ["x", 1], },
    { "name": "b", "tags": ["x", 1] },
  ],
}"#;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Node {
    name: String,
    #[serde(default)]
    depth: u32,
    #[serde(default)]
    tags: Vec<Tag>,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(untagged)]
enum Tag {
    Int(i64),
    Text(String),
}

#[test]
fn formats() {
    let tags = || vec![Tag::Text("x".into()), Tag::Int(1)];
    let expected = vec![
        Node { name: "42".into(), depth: 42, tags: vec![] },
        Node { name: "b".into(), depth: 0, tags: tags() },
        Node { name: "b".into(), depth: 0, tags: tags() },
    ];
    let yaml = yaml(YAML);
    let json = parse_json(JSON, "a.json").unwrap();
    let nodes = |config: &Value| config.get("nodes").unwrap().to::<Vec<Node>>().unwrap();
    assert_eq!(nodes(&yaml), expected);
    assert_eq!(nodes(&json), expected);
    let depth = |config: &Value| {
        config.get("nodes").unwrap().items().unwrap()[0]
            .get("depth")
            .unwrap()
            .location
            .clone()
            .unwrap()
            .to_string()
    };
    assert_eq!(depth(&yaml), "a.yaml:4:12");
    assert_eq!(depth(&json), "a.json:4:30");
}

#[test]
fn errors_have_a_location() {
    let error = |text: &str| yaml(text).to::<Node>().unwrap_err().to_string();
    assert_eq!(
        error("name: a\ndepht: 1"),
        "a.yaml:2:1: unknown field `depht`, expected one of `name`, `depth`, `tags`"
    );
    assert_eq!(error("name: a\ndepth: -1"), "a.yaml:2:8: invalid value: integer `-1`, expected u32");
    assert_eq!(error("name: a\ndepth: x"), "a.yaml:2:8: invalid type: string \"x\", expected u32");
    assert_eq!(error("depth: 1"), "a.yaml:1:1: missing field `name`");
    assert_eq!(
        parse_yaml("a: 1\na: 2", "a.yaml").unwrap_err().to_string(),
        "a.yaml:2:1: the key a is there twice"
    );
    assert!(parse_yaml("a: [1", "a.yaml").unwrap_err().to_string().starts_with("a.yaml:"));
    assert!(parse_yaml("a: 1\n---\nb: 1", "a.yaml").unwrap_err().to_string().contains("one document"));
    let json = |text: &str| parse_json(text, "a.json").unwrap_err().to_string();
    assert_eq!(json("{\"a\": 1,\n \"a\": 2}"), "a.json:2:2: the key a is there twice");
    assert!(json("{\n \"a\" 1}").starts_with("a.json:2:"), "{}", json("{\n \"a\" 1}"));
    assert!(parse_json("{a: 1}", "a.json").is_err(), "JSON with comments, not JSON5");
    assert!(load("nothing.yaml").unwrap_err().to_string().starts_with("nothing.yaml: can't read the file"));
    assert!(parse_yaml("", "a.yaml").unwrap().is_null());
    assert!(parse_json("", "a.json").unwrap().is_null());
}

#[test]
fn interpolation() {
    let values = [("port", "8080"), ("venue", "XLON"), ("empty", "")];
    let values = values.map(|(key, value)| (key.to_string(), value.to_string())).into();
    let interpolation = Interpolation::new().values("var", values);
    let apply =
        |text: &str| interpolation.apply(&yaml(&format!("a: \"{text}\""))).map(|v| v.get("a").cloned());
    let kind = |text: &str| apply(text).unwrap().map(|value| value.kind);
    assert_eq!(kind("${var:port}"), Some(Kind::Int(8080)), "gets its type");
    assert_eq!(kind("p-${var:port}/${var:venue}"), Some(Kind::String("p-8080/XLON".into())));
    assert_eq!(kind("${var:port}${var:port}"), Some(Kind::String("80808080".into())));
    assert_eq!(kind("${var:none:-7}"), Some(Kind::Int(7)));
    assert_eq!(kind("${var:none:-}"), None, "null");
    assert_eq!(kind("${var:empty}"), None);
    assert_eq!(kind("$${var:port}"), Some(Kind::String("${var:port}".into())));
    assert_eq!(kind("a $${b} ${var:port}"), Some(Kind::String("a ${b} 8080".into())));
    let error = |text: &str| apply(text).unwrap_err().to_string();
    assert_eq!(error("${var:none}"), "a.yaml:1:4: no value for ${var:none}");
    assert_eq!(error("${x:y}"), "a.yaml:1:4: unknown provider x in ${x:y}");
    assert_eq!(error("${port}"), "a.yaml:1:4: ${port} has no provider: ${provider:key}");
    assert_eq!(error("${var:port"), "a.yaml:1:4: ${ without } in ${var:port");
    assert_eq!(Interpolation::new().values("x", BTreeMap::new()).apply(&yaml("[1]")).unwrap(), yaml("[1]"));
}

#[test]
fn durations() {
    for (text, nanoseconds) in [
        ("0", 0),
        ("7ns", 7),
        ("1.5us", 1_500),
        ("2µs", 2_000),
        ("100ms", 100_000_000),
        (".5s", 500_000_000),
        ("1.5m", 90_000_000_000),
        ("1d", 86_400_000_000_000),
        ("1M", 2_629_746_000_000_000),
    ] {
        assert_eq!(duration::parse(text), Ok(Duration::from_nanos(nanoseconds)), "{text}");
    }
    for text in [
        "",
        "5",
        "s",
        "1.s",
        "1..5s",
        "-1s",
        "1 s",
        "1.0000000001s",
        "0.5ns",
        "300Y",
        "1x",
        "99999999999999999999s",
    ] {
        assert!(duration::parse(text).is_err(), "{text}");
    }
}

#[test]
fn enums_and_paths() {
    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(rename_all = "camelCase")]
    enum Mode {
        Fast,
        Every(u32),
        Window { size: u32 },
    }
    let modes = yaml("[fast, every: 3, window: { size: 2 }]").to::<Vec<Mode>>().unwrap();
    assert_eq!(modes, [Mode::Fast, Mode::Every(3), Mode::Window { size: 2 }]);
    let error = yaml("[slow]").to::<Vec<Mode>>().unwrap_err().to_string();
    assert!(error.starts_with("a.yaml:1:2: unknown variant `slow`"), "{error}");

    let config = parse_yaml("a: ref/x.csv\nb: /tmp/x.csv", "conf/a.yaml").unwrap();
    // In the folder of the config, joined with the separator of the system: `conf\ref/x.csv` on Windows
    assert_eq!(config.get("a").unwrap().path().unwrap(), Path::new("conf").join("ref/x.csv"));
    assert_eq!(config.get("b").unwrap().path().unwrap(), Path::new("/tmp/x.csv"));
}
