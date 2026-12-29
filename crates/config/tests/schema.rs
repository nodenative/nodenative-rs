//! validate(): a config against a JSON Schema, and where its errors are

use nodenative_config::{Kind, parse_json, parse_yaml, validate};

/// `file:line:column` of the n-th occurrence of a text, counted from 0
fn at(file: &str, text: &str, what: &str, n: usize) -> String {
    let offset = text.match_indices(what).nth(n).expect("the text is there").0;
    let before = &text[..offset];
    let line = before.matches('\n').count() + 1;
    let column = before.rsplit('\n').next().unwrap().chars().count() + 1;
    format!("{file}:{line}:{column}")
}

fn check(config: &str, schema: &str) -> Result<(), String> {
    let config = parse_yaml(config, "a.yaml").unwrap();
    validate(&config, &parse_yaml(schema, "schema.yaml").unwrap()).map_err(|e| e.to_string())
}

fn error(config: &str, schema: &str) -> String {
    check(config, schema).expect_err(config)
}

const NODES: &str = "
type: object
additionalProperties: false
properties:
  nodes:
    type: array
    items:
      type: object
      additionalProperties: false
      required: [type]
      properties:
        type: { type: string }
        enabled: { type: boolean }
        params: { type: object }
";

#[test]
fn a_config_that_matches() {
    check("nodes:\n  - { type: A, enabled: true, params: { x: 1 } }\n  - { type: B }\n", NODES).unwrap();
    check("{}", NODES).unwrap();
    // The same schema in JSON
    let schema = r#"{ "type": "object", "properties": { "nodes": { "type": "array" } } } // a comment"#;
    let config = parse_yaml("nodes: []", "a.yaml").unwrap();
    validate(&config, &parse_json(schema, "schema.jsonc").unwrap()).unwrap();
}

#[test]
fn the_value_that_doesnt_match() {
    let config = "nodes:\n  - { type: A }\n  - { type: A, enabled: 1 }\n";
    let why = "doesn't match the schema at /nodes/1/enabled: 1 is not of type \"boolean\"";
    assert_eq!(error(config, NODES), format!("{}: {why}", at("a.yaml", config, "1 }", 0)));
}

#[test]
fn a_key_that_the_schema_doesnt_allow() {
    // The first such key in the config, where it is, not its map; the text names all, sorted
    let config = "nodes:\n  - type: A\n    tread: x\n    thraed: y\n";
    let why = "doesn't match the schema at /nodes/0/tread: Additional properties are not allowed ('thraed', 'tread' \
               were unexpected)";
    assert_eq!(error(config, NODES), format!("{}: {why}", at("a.yaml", config, "tread", 0)));
    // At the root
    let config = "nodes: []\nnode: []\n";
    let why =
        "doesn't match the schema at /node: Additional properties are not allowed ('node' was unexpected)";
    assert_eq!(error(config, NODES), format!("{}: {why}", at("a.yaml", config, "node:", 0)));
}

#[test]
fn the_first_error_in_the_config() {
    // The validator sorts the keys: a before z
    let schema = "properties: { a: { type: integer }, z: { type: integer } }";
    let config = "z: x\na: y\n";
    let why = "doesn't match the schema at /z: \"x\" is not of type \"integer\"";
    assert_eq!(error(config, schema), format!("a.yaml:1:4: {why}"));
    // On one line: by column
    assert_eq!(error("{ z: x, a: y }", schema), format!("a.yaml:1:6: {why}"));
    let config = "nodes:\n  - type: A\n    zz: 1\n    enabled: 1\n";
    let why = "doesn't match the schema at /nodes/0/zz: Additional properties are not allowed ('zz' was unexpected)";
    assert_eq!(error(config, NODES), format!("{}: {why}", at("a.yaml", config, "zz", 0)));
}

#[test]
fn a_key_that_is_missing() {
    let config = "nodes:\n  - { enabled: true }\n";
    let why = "doesn't match the schema at /nodes/0: \"type\" is a required property";
    assert_eq!(error(config, NODES), format!("{}: {why}", at("a.yaml", config, "{", 0)));
}

#[test]
fn the_root() {
    assert_eq!(
        error("- 1\n", NODES),
        "a.yaml:1:1: doesn't match the schema at /: [1] is not of type \"object\""
    );
}

#[test]
fn keys_with_a_slash_or_a_tilde() {
    let schema = "additionalProperties: { type: integer }";
    let config = "a: 1\nb/c: 2\nd~e: x\n";
    let why = "doesn't match the schema at /d~0e: \"x\" is not of type \"integer\"";
    assert_eq!(error(config, schema), format!("{}: {why}", at("a.yaml", config, "x", 0)));
    let config = "a: 1\nb/c: x\n";
    let why = "doesn't match the schema at /b~1c: \"x\" is not of type \"integer\"";
    assert_eq!(error(config, schema), format!("{}: {why}", at("a.yaml", config, "x", 0)));
    let config = "b/c: 1\n";
    let why =
        "doesn't match the schema at /b~1c: Additional properties are not allowed ('b/c' was unexpected)";
    assert_eq!(error(config, "additionalProperties: false"), format!("a.yaml:1:1: {why}"));
    let why =
        "doesn't match the schema at /d~0e: Additional properties are not allowed ('d~e' was unexpected)";
    assert_eq!(error("d~e: 1\n", "additionalProperties: false"), format!("a.yaml:1:1: {why}"));
}

#[test]
fn not_a_schema() {
    let schema = "\n\ntype: 5\n";
    assert!(
        error("a: 1", schema).starts_with("schema.yaml:3:1: not a JSON Schema: "),
        "{}",
        error("a: 1", schema)
    );
    // A reference to another file isn't read
    let why = error("a: 1", "$ref: other.json\n");
    assert!(why.starts_with("schema.yaml:1:1: not a JSON Schema: ") && why.contains("other.json"), "{why}");
}

#[test]
fn the_draft_of_the_schema() {
    // Draft 4: exclusiveMaximum is a boolean of maximum. Draft 7: a number.
    let draft4 = "$schema: http://json-schema.org/draft-04/schema#\n\
                  properties: { a: { maximum: 10, exclusiveMaximum: true } }";
    check("a: 9", draft4).unwrap();
    assert!(error("a: 10", draft4).contains("at /a: "), "{}", error("a: 10", draft4));
    let draft7 =
        "$schema: http://json-schema.org/draft-07/schema#\nproperties: { a: { exclusiveMaximum: 10 } }";
    check("a: 9", draft7).unwrap();
    assert!(error("a: 10", draft7).contains("at /a: "), "{}", error("a: 10", draft7));
    // Draft 7 is not draft 4: a boolean exclusiveMaximum is no schema
    assert!(
        error(
            "a: 9",
            "$schema: http://json-schema.org/draft-07/schema#\nproperties: { a: { exclusiveMaximum: true } }"
        )
        .contains("not a JSON Schema")
    );
}

#[test]
fn numbers_that_json_doesnt_have() {
    // Infinities as the largest finite numbers, NaN as 0
    let schema = "properties: { a: { type: number, maximum: 10, minimum: -10 } }";
    let why = "doesn't match the schema at /a: 1.7976931348623157e+308 is greater than the maximum of 10";
    assert_eq!(error("a: .inf", schema), format!("a.yaml:1:4: {why}"));
    let why = "doesn't match the schema at /a: -1.7976931348623157e+308 is less than the minimum of -10";
    assert_eq!(error("a: -.inf", schema), format!("a.yaml:1:4: {why}"));
    check("a: .nan", schema).unwrap();
    check("a: .nan", "properties: { a: { minimum: 0, maximum: 0 } }").unwrap();
    check("a: 1.5", schema).unwrap();
}

/// A value made in code has no place: the errors that have one come first, and a key without one is at its map
#[test]
fn values_without_a_place() {
    let schema = parse_yaml("additionalProperties: { type: integer }", "schema.yaml").unwrap();
    let mut config = parse_yaml("a: x\nz: y\n", "a.yaml").unwrap();
    let Kind::Map(entries) = &mut config.kind else { panic!("a map") };
    entries[0].value.location = None;
    let why = "doesn't match the schema at /z: \"y\" is not of type \"integer\"";
    assert_eq!(validate(&config, &schema).unwrap_err().to_string(), format!("a.yaml:2:4: {why}"));
    // None has a place: the first that the validator finds
    let Kind::Map(entries) = &mut config.kind else { panic!("a map") };
    entries[1].value.location = None;
    let why = "doesn't match the schema at /a: \"x\" is not of type \"integer\"";
    assert_eq!(validate(&config, &schema).unwrap_err().to_string(), why);

    let text = "m: { k: 1 }\n";
    let mut config = parse_yaml(text, "a.yaml").unwrap();
    let Kind::Map(entries) = &mut config.kind else { panic!("a map") };
    let Kind::Map(keys) = &mut entries[0].value.kind else { panic!("a map") };
    keys[0].key_location = None;
    let schema = parse_yaml("properties: { m: { additionalProperties: false } }", "schema.yaml").unwrap();
    let why = "doesn't match the schema at /m/k: Additional properties are not allowed ('k' was unexpected)";
    assert_eq!(
        validate(&config, &schema).unwrap_err().to_string(),
        format!("{}: {why}", at("a.yaml", text, "{", 0))
    );
}

#[test]
fn every_kind_of_value() {
    let schema = r#"
type: object
properties:
  n: { type: "null" }
  b: { type: boolean }
  i: { type: integer }
  f: { type: number, not: { type: integer } }
  s: { type: string }
  l: { type: array, items: { type: integer }, minItems: 2 }
  m: { type: object, required: [k] }
"#;
    check("n: null\nb: false\ni: -3\nf: 1.5\ns: text\nl: [1, 2]\nm: { k: 1 }", schema).unwrap();
    for (config, path) in [
        ("n: 0", "/n"),
        ("b: 0", "/b"),
        ("i: 1.5", "/i"),
        ("f: 2", "/f"),
        ("s: 1", "/s"),
        ("l: [1, x]", "/l/1"),
        ("l: [1]", "/l"),
        ("m: { j: 1 }", "/m"),
    ] {
        let why = error(config, schema);
        assert!(why.contains(&format!("doesn't match the schema at {path}: ")), "{config}: {why}");
    }
}
