//! `DISCORD_TOKEN=... cargo run --example bot`
//!
//! Account bot (full backend): acts only on *your own* messages (self-commands).
//!   !ping  -> edits your message to "pong"
//!   !react -> reacts with 👍
//!   !idle  -> sets status to idle with a custom status

use rustself::full::{Account, Event, PresenceStatus};

#[tokio::main]
async fn main() -> Result<(), rustself::full::Failure> {
    let token = std::env::var("DISCORD_TOKEN").expect("set DISCORD_TOKEN");
    let account = Account::login(token).await?;

    let me = std::sync::Mutex::new(None);
    let me = std::sync::Arc::new(me);
    account
        .run(move |acct, event| {
            let me = me.clone();
            async move {
                match event {
                    Event::Ready { user, guilds, .. } => {
                        println!("logged in as {} ({} guilds)", user.name, guilds.len());
                        *me.lock().unwrap() = Some(user.id);
                    }
                    Event::Message(m) if Some(m.author.id) == *me.lock().unwrap() => {
                        match m.content.as_str() {
                            "!ping" => {
                                let _ = acct.edit(m.channel, m.id, "pong").await;
                            }
                            "!react" => {
                                let _ = acct.react(m.channel, m.id, "👍", true).await;
                            }
                            "!idle" => acct.set_status(PresenceStatus::Idle, "busy automating"),
                            _ => {}
                        }
                    }
                    Event::Disconnected => eprintln!("disconnected, recovering..."),
                    Event::Failure(f) => eprintln!("gateway stopped: {f}"),
                    _ => {}
                }
                true
            }
        })
        .await
}
