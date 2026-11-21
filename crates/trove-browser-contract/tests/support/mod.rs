#![allow(dead_code)]

use serde_json::{Value, json};
use trove_browser_contract::{
    CredentialRefresh, CredentialTarget, Error,
    rules::{Declaration, MaterialValue},
};

pub const ID: &str = "11111111-1111-4111-8111-111111111111";
pub const NOW: u64 = 1_800_000_000_000;

pub const PROVIDERS: [&str; 10] = [
    "trove.alpha",
    "trove.beta",
    "trove.gamma",
    "trove.flat-api",
    "trove.multi-origin",
    "trove.headers",
    "trove.cookie-bound",
    "trove.bearer",
    "trove.identity",
    "trove.session",
];

pub fn declaration_bytes(provider: &str) -> Vec<u8> {
    serde_json::to_vec(&declaration_json(provider)).unwrap()
}

pub fn declaration_json(provider: &str) -> Value {
    match provider {
        "trove.alpha" => json!({
            "version": 1,
            "provider": "trove.alpha",
            "collection": {
                "page_scopes": [
                    {"origin": "https://alpha.example", "include_subdomains": false},
                    {"origin": "https://alt-alpha.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "alpha.example", "names": ["auth_token", "ct0"]}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["auth_token"],
                            "allowed": ["auth_token", "ct0"],
                            "token_values": true
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.beta" => json!({
            "version": 1,
            "provider": "trove.beta",
            "collection": {
                "page_scopes": [
                    {"origin": "https://beta.example", "include_subdomains": true}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "beta.example", "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["BETA_SESS"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": true}
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.gamma" => json!({
            "version": 1,
            "provider": "trove.gamma",
            "collection": {
                "page_scopes": [
                    {"origin": "https://www.gamma.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "gamma.example", "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["session_id"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.flat-api" => json!({
            "version": 1,
            "provider": "trove.flat-api",
            "collection": {
                "page_scopes": [
                    {"origin": "https://flat.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "flat.example", "names": ["uid", "uid_sig"]}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["uid", "uid_sig"],
                            "allowed": ["uid", "uid_sig"],
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "absent", "path": ["credentials"]},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_origin"],
                        "origins": ["https://flat.example"]
                    }
                ],
                "replace": [
                    {"path": ["cookie"], "value": {"kind": "field", "id": "cookie"}, "if_absent": false},
                    {"path": ["user_agent"], "value": {"kind": "field", "id": "user_agent"}, "if_absent": false}
                ]
            }
        }),
        "trove.multi-origin" => json!({
            "version": 1,
            "provider": "trove.multi-origin",
            "collection": {
                "page_scopes": [
                    {"origin": "https://primary.example", "include_subdomains": false},
                    {"origin": "https://mirror.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "primary.example", "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["member_id", "pass_hash"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "origin_matches", "path": ["site"]}
                ],
                "replace": [
                    {"path": ["site"], "value": {"kind": "origin"}, "if_absent": true},
                    {"path": ["cookie"], "value": {"kind": "field", "id": "cookie"}, "if_absent": false},
                    {"path": ["user_agent"], "value": {"kind": "field", "id": "user_agent"}, "if_absent": false}
                ]
            }
        }),
        "trove.headers" => json!({
            "version": 1,
            "provider": "trove.headers",
            "collection": {
                "page_scopes": [
                    {"origin": "https://headers.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "request_headers_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://api.headers.example",
                            "path": "/api/v1/",
                            "path_match": "prefix",
                            "required_headers": ["authorization"],
                            "optional_headers": ["cookie", "x-client-data"]
                        },
                        "cookie_root": "headers.example"
                    }
                },
                "fields": [
                    {
                        "id": "authorization",
                        "source": {"kind": "header", "name": "authorization", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "cookie",
                        "source": {"kind": "header", "name": "cookie", "transform": "none"},
                        "required": false,
                        "validation": {
                            "kind": "cookie",
                            "required": [],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "client_data",
                        "source": {"kind": "header", "name": "x-client-data", "transform": "none"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_origin"],
                        "origins": ["https://api.headers.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "authorization": {"kind": "field", "id": "authorization"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "client_data": {"kind": "field", "id": "client_data"}
                            }
                        },
                        "if_absent": false
                    },
                    {
                        "path": ["user_agent"],
                        "value": {"kind": "field", "id": "user_agent"},
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.cookie-bound" => json!({
            "version": 1,
            "provider": "trove.cookie-bound",
            "collection": {
                "page_scopes": [
                    {"origin": "https://bound.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "request_headers_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://bound.example",
                            "path": "/api2/v2/",
                            "path_match": "prefix",
                            "required_headers": ["cookie", "x-bc", "app-token", "x-rev"],
                            "optional_headers": []
                        },
                        "cookie_root": "bound.example"
                    }
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "header", "name": "cookie", "transform": "none"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["auth_id"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "auth_id",
                        "source": {"kind": "cookie_value", "field": "cookie", "name": "auth_id"},
                        "required": true,
                        "validation": {"kind": "positive_u64"}
                    },
                    {
                        "id": "x_bc",
                        "source": {"kind": "header", "name": "x-bc", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "app_token",
                        "source": {"kind": "header", "name": "app-token", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "x_rev",
                        "source": {"kind": "header", "name": "x-rev", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {
                    "version": 1,
                    "rule_source": {
                        "url": "https://rules.bound.example/signing.json",
                        "time_unit": "milliseconds",
                        "user_id_mode": "session"
                    }
                },
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "one_of_present", "paths": [["rules"], ["rule_source"]]},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_base"],
                        "origins": ["https://bound.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "cookie": {"kind": "field", "id": "cookie"},
                                "auth_id": {"kind": "field", "id": "auth_id"},
                                "x_bc": {"kind": "field", "id": "x_bc"},
                                "app_token": {"kind": "field", "id": "app_token"},
                                "x_rev": {"kind": "field", "id": "x_rev"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.bearer" => json!({
            "version": 1,
            "provider": "trove.bearer",
            "collection": {
                "page_scopes": [
                    {"origin": "https://bearer.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "request_headers_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://api.bearer.example",
                            "path": "/drive/v1/",
                            "path_match": "prefix",
                            "required_headers": ["authorization", "x-device-id"],
                            "optional_headers": ["x-captcha-token"]
                        },
                        "cookie_root": "bearer.example"
                    }
                },
                "fields": [
                    {
                        "id": "device_id",
                        "source": {"kind": "header", "name": "x-device-id", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 256}
                    },
                    {
                        "id": "access_token",
                        "source": {"kind": "header", "name": "authorization", "transform": "strip_bearer"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "captcha_token",
                        "source": {"kind": "header", "name": "x-captcha-token", "transform": "none"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "kind_if_present", "path": ["credentials"], "expected": "browser"},
                    {
                        "kind": "allowed_origin",
                        "path": ["auth_base"],
                        "origins": ["https://auth.bearer.example"]
                    },
                    {
                        "kind": "allowed_origin",
                        "path": ["api_base"],
                        "origins": ["https://api.bearer.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "browser"},
                                "device_id": {"kind": "field", "id": "device_id"},
                                "access_token": {"kind": "field", "id": "access_token"},
                                "captcha_token": {"kind": "field", "id": "captcha_token"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.identity" => json!({
            "version": 1,
            "provider": "trove.identity",
            "collection": {
                "page_scopes": [
                    {"origin": "https://identity.example", "include_subdomains": false},
                    {"origin": "https://www.identity.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "token_identity_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://api.identity.example",
                            "path": "/api/v1/",
                            "path_match": "prefix",
                            "required_headers": ["authorization", "x-client-id", "x-session-id"],
                            "optional_headers": []
                        },
                        "cookie_root": "identity.example"
                    }
                },
                "fields": [
                    {
                        "id": "account_id",
                        "source": {"kind": "account_identity"},
                        "required": true,
                        "validation": {"kind": "positive_u64"}
                    },
                    {
                        "id": "auth_token",
                        "source": {"kind": "header", "name": "authorization", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "client_id",
                        "source": {"kind": "header", "name": "x-client-id", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "session_id",
                        "source": {"kind": "header", "name": "x-session-id", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "check_key",
                        "source": {"kind": "session_check_key"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_base"],
                        "origins": ["https://api.identity.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "account_id": {"kind": "field", "id": "account_id"},
                                "auth_token": {"kind": "field", "id": "auth_token"},
                                "client_id": {"kind": "field", "id": "client_id"},
                                "session_id": {"kind": "field", "id": "session_id"},
                                "check_key": {"kind": "field", "id": "check_key"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.session" => json!({
            "version": 1,
            "provider": "trove.session",
            "collection": {
                "page_scopes": [
                    {"origin": "https://www.session.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "session_capture_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://www.session.example",
                            "path": "/api/user/info",
                            "path_match": "exact",
                            "required_headers": ["authorization"],
                            "optional_headers": []
                        },
                        "cookie_root": "session.example"
                    }
                },
                "fields": [
                    {
                        "id": "secret",
                        "source": {"kind": "query", "name": "secret"},
                        "required": true,
                        "validation": {"kind": "hex", "length": 16}
                    },
                    {
                        "id": "capture",
                        "source": {"kind": "session_capture"},
                        "required": true,
                        "validation": {"kind": "capture_v1"}
                    }
                ]
            },
            "context": {
                "initial": {},
                "guards": [
                    {"kind": "only_keys", "path": [], "keys": ["browser", "secret"]}
                ],
                "replace": [
                    {
                        "path": ["browser"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "version": {"kind": "constant", "value": 1},
                                "capture": {"kind": "field", "id": "capture"}
                            }
                        },
                        "if_absent": false
                    },
                    {
                        "path": ["secret"],
                        "value": {"kind": "field", "id": "secret"},
                        "if_absent": false
                    }
                ]
            }
        }),
        other => panic!("unknown synthetic fixture provider: {other}"),
    }
}

pub fn declaration(provider: &str) -> Declaration {
    Declaration::parse(&declaration_bytes(provider)).unwrap()
}

pub fn target(provider: &str, expires_at_ms: u64) -> CredentialTarget {
    let declaration = declaration(provider);
    CredentialTarget {
        version: 1,
        session_id: ID.into(),
        provider: provider.into(),
        account_id: "22222222-2222-4222-8222-222222222222".into(),
        account_label: "Synthetic browser account".into(),
        remote_id: "selected-remote".into(),
        node_id: "selected-node".into(),
        account_revision: "1".into(),
        credential_revision: "0".into(),
        expires_at_ms,
        rule_ref: declaration.rule_ref("fixture-artifact-v1").unwrap(),
        collection: declaration.collection,
    }
}

/// Fixture inputs only. No collection or context-mapping implementation here.
pub fn refresh_json(provider: &str, origin: &str, fields: Value, now: u64) -> Value {
    let materials: Vec<_> = fields.as_object().unwrap().iter().filter(|(_, value)| !value.is_null())
        .map(|(id, value)| json!({"id":id,"value":{"kind":if id == "capture" {"capture_v1"} else {"text"},"value":value}})).collect();
    json!({"version":1,"request_id":ID,"session_id":ID,"provider":provider,
        "origin":origin,"captured_at_ms":now,"expires_at_ms":now+60_000,
        "rule_ref":declaration(provider).rule_ref("fixture-artifact-v1").unwrap(),"materials":materials})
}

pub fn refresh(provider: &str, origin: &str, fields: Value, now: u64) -> CredentialRefresh {
    serde_json::from_value(refresh_json(provider, origin, fields, now)).unwrap()
}

pub fn check(value: &CredentialRefresh, now: u64) -> Result<(), Error> {
    // The target stays bound to the original declaration even if the submitted
    // provider is changed by a negative case.
    value.validate_for(
        &target(&value.rule_ref.provider, now.saturating_add(300_000)),
        now,
    )
}

pub fn text<'a>(value: &'a CredentialRefresh, id: &str) -> &'a str {
    let MaterialValue::Text(value) = &value.materials.iter().find(|m| m.id == id).unwrap().value
    else {
        panic!("text fixture")
    };
    value
}

pub fn text_mut<'a>(value: &'a mut CredentialRefresh, id: &str) -> &'a mut String {
    let MaterialValue::Text(value) = &mut value
        .materials
        .iter_mut()
        .find(|m| m.id == id)
        .unwrap()
        .value
    else {
        panic!("text fixture")
    };
    value
}

pub fn capture_mut(value: &mut CredentialRefresh) -> &mut trove_browser_contract::Capture {
    let MaterialValue::CaptureV1(value) = &mut value
        .materials
        .iter_mut()
        .find(|m| m.id == "capture")
        .unwrap()
        .value
    else {
        panic!("capture fixture")
    };
    value
}
