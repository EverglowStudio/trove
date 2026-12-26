use std::time::Duration;
use tokio::time::{sleep, timeout};
use weft_liberika::live::{Observations, Player};

pub(super) async fn first_frame(
    player: &Player,
    generation: u64,
    size: (u32, u32),
    limit: Duration,
) -> Observations {
    timeout(limit, async {
        loop {
            let sample = player.observations();
            if sample.generation == generation
                && sample.frames > 0
                && sample.first_report_position_us.is_some()
            {
                return sample;
            }
            player.draw(size.0, size.1, 1., 1. / 60.).unwrap();
            sleep(Duration::from_millis(12)).await;
        }
    })
    .await
    .expect("no presented frame for the requested generation")
}
