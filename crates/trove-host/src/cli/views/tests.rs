use super::*;

const FIRST: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const SECOND: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const MOUNT: &str = "11111111-1111-4111-8111-111111111111";

#[test]
fn selections_accept_multiple_unicode_components_and_normalize_before_deduplication() {
    let values = [
        format!("{FIRST}=评分影片"),
        format!("{SECOND}=Cafe\u{301}=精选"),
    ];
    let selected = parse(&values).unwrap();
    assert_eq!(selected[0].name, "评分影片");
    assert_eq!(selected[1].name, "Café=精选");
    let selected = parse(&[format!("{FIRST}/source/data=stash")]).unwrap();
    assert_eq!(selected[0].path, ["source", "data"]);
    assert_eq!(selected[0].name, "stash");
    assert!(parse(&[]).unwrap().is_empty());
    assert!(parse(&[format!("{FIRST}=Café"), format!("{SECOND}=Cafe\u{301}")]).is_err());
    assert!(
        parse(&[
            format!("{FIRST}=first"),
            format!("{}=second", FIRST.to_uppercase())
        ])
        .is_err()
    );
}

#[test]
fn selections_reject_invalid_pairs_and_components_without_echoing_input() {
    for value in [
        "private-invalid-input".into(),
        "private-invalid-input=name".into(),
        "=private-name".into(),
        format!("{FIRST}="),
        format!("{FIRST}= \t"),
        format!("{FIRST}=."),
        format!("{FIRST}=.."),
        format!("{FIRST}=/private-path"),
        format!("{FIRST}=private/path"),
        format!("{FIRST}=private\\path"),
        format!("{FIRST}=private\0name"),
        format!("{FIRST}=private\nname"),
        format!("{FIRST}=.weft-publish-private"),
        format!("{FIRST}//data=stash"),
        format!("{FIRST}/../data=stash"),
        format!("{FIRST}/data/=stash"),
        format!("{FIRST}={}", "片".repeat(86)),
    ] {
        let error = parse(std::slice::from_ref(&value)).unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
        let diagnostic = error.to_string();
        assert!(!diagnostic.contains("private"));
        assert!(!diagnostic.contains(FIRST));
        assert!(!diagnostic.contains(&"片".repeat(86)));
    }
    assert!(parse(&[format!("{FIRST}=评分"), format!("{SECOND}=评分")]).is_err());
    let values: Vec<_> = (0..33)
        .map(|index| format!("{}=view-{index}", uuid::Uuid::from_u128(index)))
        .collect();
    assert!(parse(&values[..32]).is_ok());
    assert!(parse(&values).is_err());
}

#[test]
fn publication_identity_is_stable_and_scoped_to_the_actual_mount_root_and_view() {
    let parent = OccurrenceId(17);
    let boundary = identity(b"boundary", MOUNT, parent, FIRST);
    let operation = identity(b"publication", MOUNT, parent, FIRST);
    // These persisted identities must not silently change across daemon builds.
    assert_eq!(boundary, "775767bc-6f2e-8872-b84e-bbca808d9278");
    assert_eq!(operation, "3c2ec325-1572-8e63-8dd4-7a395beb26f7");
    assert_ne!(boundary, identity(b"boundary", MOUNT, parent, SECOND));
    assert_ne!(boundary, identity(b"boundary", SECOND, parent, FIRST));
    assert_ne!(
        boundary,
        identity(b"boundary", MOUNT, OccurrenceId(18), FIRST)
    );
}
