//! The cost of matching URI templates on paths, in nanoseconds. `bench/cpp/uri_template.cpp` has the same cases and
//! the same harness for the C++ nodenative; `bench/compare.sh` runs both.

use std::hint::black_box;
use std::time::Instant;

use nodenative_http::{End, UriFormats, UriTemplate, UriValue};

/// Calls of a sample
const CALLS: u32 = 10_000;

/// Prints the time of one operation: the fastest sample, the median and the 99th percentile. `CASE=...` runs only the
/// cases that contain the text.
fn measure(name: &str, samples: usize, mut sample: impl FnMut() -> f64) {
    if std::env::var("CASE").is_ok_and(|case| !name.contains(&case)) {
        return;
    }
    sample(); // warm up
    let mut times: Vec<f64> = (0..samples).map(|_| sample()).collect();
    times.sort_by(f64::total_cmp);
    println!("{name}\t{:.2}\t{:.2}\t{:.2}", times[0], times[samples / 2], times[samples * 99 / 100]);
}

/// The time of one call of `f`
fn each(mut f: impl FnMut()) -> f64 {
    let start = Instant::now();
    for _ in 0..CALLS {
        f();
    }
    start.elapsed().as_nanos() as f64 / f64::from(CALLS)
}

/// Matches a template on a path, without values
fn matching(name: &str, template: &UriTemplate, path: &str, end: End) {
    assert!(template.matches(path, end).is_some(), "{name}");
    measure(name, 201, || {
        each(|| {
            black_box(black_box(template).matches(black_box(path), end));
        })
    });
}

/// Matches a template on a path, with values: one value for all the calls, as a server keeps one per request
fn extracting(name: &str, template: &UriTemplate, path: &str, end: End) {
    let mut values = UriValue::default();
    assert!(template.extract(path, end, &mut values).is_some(), "{name}");
    measure(name, 201, || {
        each(|| {
            black_box(black_box(template).extract(black_box(path), end, &mut values));
        })
    });
}

fn main() {
    let mut formats = UriFormats::default();
    formats.add("Airport", "[A-Z]{3}").unwrap().add("Leg", "{from:Airport}-{to:Airport}").unwrap();
    let literal = UriTemplate::new("/api/orders").unwrap();
    let users = UriTemplate::new("/users/{id}/roles").unwrap();
    let two = UriTemplate::new("/{a}-{b}").unwrap();
    let flights = UriTemplate::with_formats("/flights/{leg:Leg}", &formats).unwrap();
    let routes: Vec<UriTemplate> =
        (0..20).map(|i| UriTemplate::new(&format!("/r{i}/{{id}}")).unwrap()).collect();

    matching("literal, segments", &literal, "/api/orders/42", End::Segments);
    matching("simple, match", &users, "/users/42/roles", End::Whole);
    extracting("simple, extract", &users, "/users/42/roles", End::Whole);
    extracting("simple, extract, backtracking", &two, "/x-y-z", End::Whole);
    matching("regex, match", &flights, "/flights/LHR-JFK", End::Whole);
    extracting("regex, extract", &flights, "/flights/LHR-JFK", End::Whole);
    measure("20 routes on a path", 201, || {
        each(|| {
            for route in black_box(&routes) {
                black_box(route.matches(black_box("/r19/7"), End::Whole));
            }
        })
    });
}
