use adx_apiserver::e2b::CreateRequest;
use serde_json::{json, Value};

fn valid(request: Value) -> bool {
    serde_json::from_value::<CreateRequest>(request).is_ok_and(|input| input.validate().is_ok())
}

#[test]
fn browser_requires_versioned_private_endpoint_and_named_profile() {
    let browser = json!({"version":1,"profile":"personal","authMode":"Token"});
    assert!(valid(json!({"adxBrowser":browser})));
    assert!(!valid(
        json!({"adxBrowser":{"version":1,"profile":"personal"}})
    ));
    assert!(!valid(
        json!({"adxBrowser":{"version":1,"profile":"../work","authMode":"Token"}})
    ));
    assert!(!valid(
        json!({"adxBrowser":{"version":2,"profile":"work","authMode":"Token"}})
    ));
    assert!(!valid(
        json!({"adxBrowser":browser,"network":{"allowPublicTraffic":true}})
    ));
    assert!(valid(json!({"adxBrowser":browser,"timeout":86400})));
    assert!(!valid(json!({"adxBrowser":browser,"timeout":86401})));
}

#[test]
fn computer_requires_named_browser_and_private_versioned_endpoints() {
    let browser = json!({"version":1,"profile":"personal","authMode":"Token"});
    let computer = json!({"version":1,"authMode":"Token"});
    assert!(valid(json!({"adxComputer":computer,"adxBrowser":browser})));
    assert!(!valid(json!({"adxComputer":computer})));
    for bad in [
        json!({}),
        json!({"version":1}),
        json!({"version":2,"authMode":"Token"}),
        json!({"version":1,"authMode":"None"}),
        json!({"version":1,"authMode":"Token","port":8080}),
    ] {
        assert!(!valid(json!({"adxBrowser":browser,"adxComputer":bad})));
    }
    assert!(!valid(
        json!({"adxBrowser":browser,"adxComputer":computer,"network":{"allowPublicTraffic":true}})
    ));
}
