use super::*;

#[test]
fn stream_projection_keeps_actual_noncontiguous_indices_and_optional_facts() {
    use weft_media_derive::{VideoStreamInfo as Info, VideoStreamKind as Kind};
    let video = stream(Info {
        index: 17,
        kind: Kind::Video,
        codec: "h264".into(),
        time_base: "1/90000".into(),
        width: Some(1920),
        height: Some(1080),
        sample_rate: None,
        channels: None,
    });
    let audio = stream(Info {
        index: 42,
        kind: Kind::Audio,
        codec: "aac".into(),
        time_base: "1/48000".into(),
        width: None,
        height: None,
        sample_rate: Some(48000),
        channels: Some(2),
    });
    assert_eq!((video.index, audio.index), (17, 42));
    assert_eq!(
        (video.kind, audio.kind),
        (VideoStreamKind::Video, VideoStreamKind::Audio)
    );
    assert_eq!(
        (video.width, video.height, video.sample_rate),
        (Some(1920), Some(1080), None)
    );
    assert_eq!(
        (audio.sample_rate, audio.channels, audio.width),
        (Some(48000), Some(2), None)
    );
    assert_eq!(video.codec, "h264");
    assert_eq!(audio.time_base, "1/48000");
    for (input, expected) in [
        (Kind::Subtitle, VideoStreamKind::Subtitle),
        (Kind::Other, VideoStreamKind::Other),
    ] {
        assert_eq!(
            stream(Info {
                index: 91,
                kind: input,
                codec: "text".into(),
                time_base: "1/1000".into(),
                width: None,
                height: None,
                sample_rate: None,
                channels: None
            })
            .kind,
            expected
        );
    }
}
