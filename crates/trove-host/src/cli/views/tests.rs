use super::*;

const FIRST: &str = "aaaaaaaa-aaaa-7aaa-8aaa-aaaaaaaaaaaa";
const SECOND: &str = "bbbbbbbb-bbbb-7bbb-8bbb-bbbbbbbbbbbb";
const MOUNT: &str = "11111111-1111-7111-8111-111111111111";

#[test]
fn selections_accept_multiple_unicode_components_and_normalize_before_deduplication() {
    let values = [
        format!("{FIRST}=评分影片"),
        format!("{SECOND}=Cafe\u{301}=精选"),
    ];
    let selected = parse(&values, true).unwrap();
    assert_eq!(selected[0].name, "评分影片");
    assert_eq!(selected[1].name, "Café=精选");
    let selected = parse(&[format!("{FIRST}/source/data=stash")], true).unwrap();
    assert_eq!(selected[0].path, ["source", "data"]);
    assert_eq!(selected[0].name, "stash");
    assert!(parse(&[], true).unwrap().is_empty());
    assert!(
        parse(
            &[format!("{FIRST}=Café"), format!("{SECOND}=Cafe\u{301}")],
            true
        )
        .is_err()
    );
    assert!(
        parse(
            &[
                format!("{FIRST}=first"),
                format!("{}=second", FIRST.to_uppercase())
            ],
            true
        )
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
        let error = parse(std::slice::from_ref(&value), true).unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
        let diagnostic = error.to_string();
        assert!(!diagnostic.contains("private"));
        assert!(!diagnostic.contains(FIRST));
        assert!(!diagnostic.contains(&"片".repeat(86)));
    }
    assert!(parse(&[format!("{FIRST}=评分"), format!("{SECOND}=评分")], true).is_err());
}

#[test]
fn managed_volumes_reserve_one_directory_for_recovery() {
    let recent = [format!(
        "{FIRST}={}",
        trove_host::mount::RECENTLY_DELETED_NAME
    )];
    assert!(parse(&recent, true).is_err());
    assert!(parse(&recent, false).is_ok());
    let values: Vec<_> = (0..33)
        .map(|index| format!("{}=view-{index}", uuid::Uuid::now_v7()))
        .collect();
    assert!(parse(&values[..31], true).is_ok());
    assert!(parse(&values[..32], true).is_err());
    assert!(parse(&values[..32], false).is_ok());
    assert!(parse(&values, false).is_err());
}

#[test]
fn publication_identity_is_stable_and_scoped_to_the_actual_mount_root_and_view() {
    let parent = OccurrenceId(17);
    let boundary = identity_key(b"boundary", MOUNT, parent, FIRST);
    let operation = identity_key(b"publication", MOUNT, parent, FIRST);
    // These natural keys address the persisted UUID reservations across restarts.
    let hex = |key: [u8; 32]| format!("{:x}", sha2::digest::Output::<Sha256>::from(key));
    assert_eq!(
        hex(boundary),
        "73fe2f378ad7cb6f48f73b5000c320ee7d4e4598a5a1b48090746d2da084da86"
    );
    assert_eq!(
        hex(operation),
        "8738c82a8154aa86911187b8439b6ffdd31415f994cfc395aebfb8fc89cf943d"
    );
    assert_ne!(boundary, identity_key(b"boundary", MOUNT, parent, SECOND));
    assert_ne!(boundary, identity_key(b"boundary", SECOND, parent, FIRST));
    assert_ne!(
        boundary,
        identity_key(b"boundary", MOUNT, OccurrenceId(18), FIRST)
    );
}
