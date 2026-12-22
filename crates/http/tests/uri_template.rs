//! The tests of the C++ UriTemplate (test/UriTemplate*_test.cpp), and the cases where Rust differs

use nodenative_http::{End, UriFormats, UriTemplate, UriValue};
use regex_lite::Regex;

/// The formats of the C++ tests
fn formats() -> UriFormats {
    let mut formats = UriFormats::default();
    formats
        .add("formatName1", r"(?:[A-Z0-9\-]{2}|[A-Z]{3})")
        .and_then(|f| f.add("FormatName2", "[0-9]{1,4}[A-Z]?"))
        .and_then(|f| f.add("FormatName3", "[0-9]{2}[A-Z]{3}[0-9]{2}"))
        .and_then(|f| f.add("FormatComplex", "{format1:formatName1}_{number:FormatName2}/{date:FormatName3}"))
        .and_then(|f| f.add("FormatName6", "[A-Z]{3}"))
        .and_then(|f| f.add("FormatName4", "{complex:FormatComplex}/someText/{format5:FormatName6}"))
        .unwrap();
    formats
}

fn template(text: &str) -> UriTemplate {
    UriTemplate::with_formats(text, &formats()).unwrap()
}

/// The patterns of a template
fn check(text: &str, pattern: &str, extract_pattern: &str) {
    let template = template(text);
    assert_eq!(template.text(), text);
    assert_eq!(template.pattern(), pattern, "{text}");
    assert_eq!(template.extract_pattern(), extract_pattern, "{text}");
}

/// What a template matches of a path, `<none>` for no match
fn matched(template: &UriTemplate, path: &str, end: End) -> String {
    let length = template.matches(path, end);
    let mut values = UriValue::default();
    assert_eq!(template.extract(path, end, &mut values), length, "{template:?} on {path}");
    length.map_or("<none>".into(), |length| path[..length].into())
}

#[test]
fn patterns() {
    check("simpleText123", "simpleText123", "simpleText123");
    check("simpleText[A-Z]+", "simpleText[A-Z]+", "simpleText[A-Z]+");
    check("simpleText(?:[A-Z]+)", "simpleText(?:[A-Z]+)", "simpleText(?:[A-Z]+)");
    check(
        "someText{par1:formatName1}",
        r"someText(?:[A-Z0-9\-]{2}|[A-Z]{3})",
        r"someText((?:[A-Z0-9\-]{2}|[A-Z]{3}))",
    );
    check(
        "someText/{par1:FormatName4}",
        r"someText/(?:[A-Z0-9\-]{2}|[A-Z]{3})_[0-9]{1,4}[A-Z]?/[0-9]{2}[A-Z]{3}[0-9]{2}/someText/[A-Z]{3}",
        r"someText/((((?:[A-Z0-9\-]{2}|[A-Z]{3}))_([0-9]{1,4}[A-Z]?)/([0-9]{2}[A-Z]{3}[0-9]{2}))/someText/([A-Z]{3}))",
    );
    check(":key/simpleText123", "[^/]+/simpleText123", "([^/]+)/simpleText123");
    check("simpleText123/:key", "simpleText123/[^/]+", "simpleText123/([^/]+)");
    check(
        "simpleText123/:key/SomeOtherText",
        "simpleText123/[^/]+/SomeOtherText",
        "simpleText123/([^/]+)/SomeOtherText",
    );
    check("{key}/simpleText123", "[^/]+/simpleText123", "([^/]+)/simpleText123");
    check("simpleText123/{key}", "simpleText123/[^/]+", "simpleText123/([^/]+)");
}

#[test]
fn formats_of_formats() {
    let mut formats = UriFormats::default();
    formats.add("Text", "someTextValue").unwrap();
    assert_eq!(formats.get("Text").unwrap().extract_pattern(), "someTextValue");
    formats.add("Par1", "Before1[A-Z]+After1").unwrap();
    formats.add("Par2", "Before2[A-Z]+{par1:Par1}After2").unwrap();
    formats.add("Outer", "Before{par1:Par2}After").unwrap();
    let outer = formats.get("Outer").unwrap();
    assert_eq!(outer.pattern(), "BeforeBefore2[A-Z]+Before1[A-Z]+After1After2After");
    assert_eq!(outer.extract_pattern(), "Before(Before2[A-Z]+(Before1[A-Z]+After1)After2)After");
    let template = UriTemplate::with_formats("/x/{outer:Outer}", &formats).unwrap();
    let mut values = UriValue::default();
    assert_eq!(
        template.extract("/x/BeforeBefore2ABefore1BAfter1After2After", End::Whole, &mut values),
        Some(42)
    );
    let par2 = values.get("outer").unwrap().get("par1").unwrap();
    assert_eq!(par2.text(), "Before2ABefore1BAfter1After2");
    assert_eq!(par2.str("par1"), Some("Before1BAfter1"));
}

#[test]
fn format_errors() {
    let mut formats = UriFormats::default();
    formats.add("Same", "sameTextValue").unwrap();
    let twice = formats.add("Same", "sameTextValue").unwrap_err();
    assert_eq!(twice.to_string(), "URI template \"sameTextValue\": the format Same exists already");
    let group = formats.add("Group", "(CapturingGroup)").unwrap_err();
    assert_eq!(group.to_string(), "URI template \"(CapturingGroup)\": a capturing group: use (?:...)");
    assert!(formats.get("Group").is_none());
}

#[test]
fn values_of_formats() {
    let mut values = UriValue::default();
    assert_eq!(template("someText").extract("someText", End::Whole, &mut values), Some(8));
    assert!(values.is_empty());
    assert_eq!(values.text(), "someText");

    let simple = template("someText/{par1:formatName1}");
    assert_eq!(simple.extract("someText/AB", End::Whole, &mut values), Some(11));
    assert_eq!(values.len(), 1);
    assert_eq!(values.str("par1"), Some("AB"));
    assert!(values.get("par1").unwrap().is_empty());
    assert_eq!(simple.matches("1someText/AB", End::Whole), None);
    assert_eq!(simple.matches("1someText/AB", End::Prefix), None);
    assert_eq!(simple.matches("someText/AB2", End::Whole), None);
    assert_eq!(simple.matches("someText/AB2", End::Prefix), Some(11));

    let complex = template("someText/{someText:FormatName4}/longUri/{format1:formatName1}");
    let mut values = UriValue::default();
    let path = "someText/AC_1234/01JAN15/someText/ABC/longUri/AB";
    assert_eq!(complex.extract(path, End::Whole, &mut values), Some(path.len()));
    assert_eq!(values.len(), 2);
    let some_text = values.get("someText").unwrap();
    assert_eq!(some_text.text(), "AC_1234/01JAN15/someText/ABC");
    assert_eq!(some_text.len(), 2);
    let inner = some_text.get("complex").unwrap();
    assert_eq!(inner.text(), "AC_1234/01JAN15");
    assert_eq!(inner.len(), 3);
    assert_eq!(inner.str("format1"), Some("AC"));
    assert_eq!(inner.str("number"), Some("1234"));
    assert_eq!(inner.str("date"), Some("01JAN15"));
    assert_eq!(some_text.str("format5"), Some("ABC"));
    assert!(some_text.get("format5").unwrap().is_empty());
    assert_eq!(values.str("format1"), Some("AB"));
    let names: Vec<&str> = values.children().map(|(name, _)| name).collect();
    assert_eq!(names, ["format1", "someText"]);
}

#[test]
fn extract_replaces_values() {
    let mut values = UriValue::default();
    template("/a/{x:FormatComplex}").extract("/a/AC_1/01JAN15", End::Whole, &mut values).unwrap();
    assert_eq!(values.get("x").unwrap().len(), 3);
    // Another template, the same name: the value and its children are replaced, the other values stay
    template("/b/{x}/{y}").extract("/b/1/2", End::Whole, &mut values).unwrap();
    assert_eq!(values.text(), "/b/1/2");
    assert_eq!(values.str("x"), Some("1"));
    assert!(values.get("x").unwrap().is_empty());
    template("/c/{z}").extract("/c/3", End::Whole, &mut values).unwrap();
    assert_eq!((values.str("x"), values.str("y"), values.str("z")), (Some("1"), Some("2"), Some("3")));
    // Another format: only its own children
    let mut formats = formats();
    formats.add("Other", "{format1:formatName1}~{other:FormatName6}").unwrap();
    let other = UriTemplate::with_formats("/d/{x:Other}", &formats).unwrap();
    template("/a/{x:FormatComplex}").extract("/a/AC_1/01JAN15", End::Whole, &mut values).unwrap();
    other.extract("/d/AB~XYZ", End::Whole, &mut values).unwrap();
    let x = values.get("x").unwrap();
    let names: Vec<&str> = x.children().map(|(name, _)| name).collect();
    assert_eq!(names, ["format1", "other"]);
    assert_eq!((x.str("format1"), x.str("other")), (Some("AB"), Some("XYZ")));
    // A plain parameter of a template with a format: without children
    template("/e/{x}/{f:FormatName6}").extract("/e/1/ABC", End::Whole, &mut values).unwrap();
    assert!(values.get("x").unwrap().is_empty());
    // No match: nothing changes
    assert_eq!(template("/c/{z}").extract("/d/4", End::Whole, &mut values), None);
    assert_eq!((values.text(), values.str("z")), ("/e/1/ABC", Some("3")));
}

#[test]
fn simple() {
    let users = template("/users/{id}/roles");
    assert!(users.is_simple());
    assert!(!users.is_literal());
    assert_eq!(users.params(), ["id"]);
    let mut values = UriValue::default();
    assert_eq!(users.extract("/users/42/roles", End::Whole, &mut values), Some(15));
    assert_eq!(values.str("id"), Some("42"));
    assert_eq!(values.text(), "/users/42/roles");
    for path in ["/users//roles", "/users/4/2/roles", "/users/42/role"] {
        assert_eq!(users.extract(path, End::Whole, &mut values), None, "{path}");
    }
    for (text, path, value) in [
        (":key/simpleText123", "123/simpleText123", "123"),
        ("simpleText123/:key", "simpleText123/abc", "abc"),
        ("simpleText123/:key/SomeOtherText", "simpleText123/abc/SomeOtherText", "abc"),
        ("{key}/simpleText123", "123/simpleText123", "123"),
        ("simpleText123/{key}", "simpleText123/abc", "abc"),
        ("simpleText123/{key}/SomeOtherText", "simpleText123/abc/SomeOtherText", "abc"),
    ] {
        assert_eq!(template(text).extract(path, End::Whole, &mut values), Some(path.len()), "{text}");
        assert_eq!(values.str("key"), Some(value));
    }
    // The parameter takes the most that lets the rest match, as [^/]+ would
    assert!(template("/files/{name}.json").extract("/files/a.b.json", End::Whole, &mut values).is_some());
    assert_eq!(values.str("name"), Some("a.b"));
    assert!(template("/{a}-{b}").extract("/x-y-z", End::Whole, &mut values).is_some());
    assert_eq!((values.str("a"), values.str("b")), (Some("x-y"), Some("z")));
    // '.' is still any character
    let dot = template("/v1.0/status");
    assert!(dot.is_simple() && !dot.is_literal());
    assert_eq!(matched(&dot, "/v1.0/status", End::Whole), "/v1.0/status");
    assert_eq!(matched(&dot, "/v1x0/status", End::Whole), "/v1x0/status");
    assert_eq!(matched(&dot, "/v1é0/status", End::Whole), "/v1é0/status");
    // Regular expressions and formats use a regular expression
    assert!(!template("/a[0-9]+").is_simple());
    assert!(!template("/(?:a|b)").is_simple());
    assert!(!template("/{a:FormatName6}").is_simple());
    assert!(template("/plain").is_literal());
}

#[test]
fn ends() {
    for text in ["/api", "/a.i", "/a[p]i"] {
        let api = template(text);
        assert_eq!(matched(&api, "/api", End::Whole), "/api", "{text}");
        assert_eq!(matched(&api, "/api/x", End::Whole), "<none>", "{text}");
        assert_eq!(matched(&api, "/api", End::Segments), "/api", "{text}");
        assert_eq!(matched(&api, "/api/x", End::Segments), "/api", "{text}");
        assert_eq!(matched(&api, "/apis", End::Segments), "<none>", "{text}");
        assert_eq!(matched(&api, "/ap", End::Segments), "<none>", "{text}");
        assert_eq!(matched(&api, "/apis", End::Prefix), "/api", "{text}");
    }
    // A template that ends with '/' matches a segment after it
    assert_eq!(matched(&template("/api/"), "/api/x", End::Segments), "/api/");
    assert_eq!(matched(&template("/"), "/anything/else", End::Segments), "/");
    // A parameter at the end with Segments: the whole segment
    assert_eq!(matched(&template("/u/:id"), "/u/42/roles", End::Segments), "/u/42");
    assert_eq!(matched(&template("/u/:id"), "/u/42/roles", End::Prefix), "/u/42");
    assert_eq!(matched(&template("/u/{id:FormatName6}"), "/u/ABC/roles", End::Segments), "/u/ABC");
    assert_eq!(matched(&template("/u/{id:FormatName6}"), "/u/ABCD", End::Segments), "<none>");
    assert_eq!(matched(&template("/u/{id:FormatName6}"), "/u/ABCD", End::Prefix), "/u/ABC");
}

/// The matcher of simple templates finds what their regular expression finds, with the same values
#[test]
fn same_as_regex() {
    let templates = [
        "/users/{id}",
        "/users/:id/roles",
        "/f/{name}.json",
        "/{a}-{b}",
        "/{a}.{b}/x",
        "/v1.0/{x}",
        "/",
        "/{a}{b}",
        "/x/:y",
        "{a}/{b}",
        "/{a}.",
        "/.{a}",
    ];
    let paths = [
        "/users/42",
        "/users/42/roles",
        "/f/a.b.json",
        "/x-y-z",
        "/a.b/x",
        "/v1.0/s",
        "/",
        "/v1x0/s/t",
        "/ab",
        "a/b",
        "/users/",
        "/f/.json",
        "/-",
        "/a.b.c/x",
        "/users/4/2",
        "//",
        "/é-ü",
        "/aé.b/x",
        "/f/é.json",
        "/aé",
        "/éa",
        "/x/é",
        "/v1é0/é",
    ];
    for text in templates {
        let template = UriTemplate::new(text).unwrap();
        assert!(template.is_simple(), "{text}");
        let whole = Regex::new(&format!("^(?:{})$", template.extract_pattern())).unwrap();
        let start = Regex::new(&format!("^(?:{})", template.extract_pattern())).unwrap();
        for path in paths {
            for (end, regex) in [(End::Whole, &whole), (End::Prefix, &start)] {
                let found = regex.captures(path);
                let mut values = UriValue::default();
                let length = template.extract(path, end, &mut values);
                assert_eq!(length, found.as_ref().map(|all| all[0].len()), "{text} on {path}, {end:?}");
                assert_eq!(template.matches(path, end), length, "{text} on {path}, {end:?}");
                let Some(found) = found else { continue };
                for (i, name) in template.params().iter().enumerate() {
                    assert_eq!(values.str(name), Some(&found[i + 1]), "{text} on {path}, {end:?}");
                }
            }
        }
    }
}

#[test]
fn errors() {
    let error = |text: &str| UriTemplate::with_formats(text, &formats()).unwrap_err().to_string();
    assert_eq!(error("/{a}/{a}"), "URI template \"/{a}/{a}\": the parameter a twice");
    assert_eq!(error("/:a/{a:FormatName6}"), "URI template \"/:a/{a:FormatName6}\": the parameter a twice");
    assert_eq!(
        error("someText/{par1:formatName1}/{par1:FormatComplex}"),
        "URI template \"someText/{par1:formatName1}/{par1:FormatComplex}\": the parameter par1 twice"
    );
    assert_eq!(error("/{a:NoSuchFormat}"), "URI template \"/{a:NoSuchFormat}\": no format NoSuchFormat");
    assert_eq!(error("/{a:}"), "URI template \"/{a:}\": no format ");
    assert_eq!(error("/(a|b)"), "URI template \"/(a|b)\": a capturing group: use (?:...)");
    assert_eq!(
        error("simpleText([A-Z]+)"),
        "URI template \"simpleText([A-Z]+)\": a capturing group: use (?:...)"
    );
    assert_eq!(error("/[a](b)"), "URI template \"/[a](b)\": a capturing group: use (?:...)");
    assert!(error("/a[").starts_with("URI template \"/a[\": "), "{}", error("/a["));
    // Not capturing groups
    for text in ["/(?:a|b)", r"/\(a\)", "/[(]a[)]", "/[]()]", "/[a(b]"] {
        assert!(UriTemplate::new(text).is_ok(), "{text}");
    }
    // Not a parameter: kept as text
    for text in ["/a{2}", "/(?:a)", "/:1", "/a:b", "/{1}"] {
        assert!(UriTemplate::new(text).unwrap().params().is_empty(), "{text}");
    }
    assert_eq!(matched(&template("/a:b"), "/a:b", End::Whole), "/a:b");
    assert_eq!(matched(&template("/a{2}"), "/aa", End::Whole), "/aa");
}

#[test]
fn many_parameters() {
    // More than the 8 captures kept on the stack
    let text: String = (0..10).map(|i| format!("/{{p{i}}}")).collect();
    let path: String = (0..10).map(|i| format!("/v{i}")).collect();
    let mut values = UriValue::default();
    assert_eq!(template(&text).extract(&path, End::Whole, &mut values), Some(path.len()));
    for i in 0..10 {
        assert_eq!(values.str(&format!("p{i}")), Some(format!("v{i}").as_str()));
    }
}
