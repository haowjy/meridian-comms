//! The command a person types (on Slack, `/agent`): its first word says what
//! it does. A session or a project with a message sends the message the way
//! the form does (`form.rs`); `list`, or nothing, opens the popup of
//! sessions; `help` says how. A word that is none of these is an error: it is
//! never guessed into an inbox.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use super::form::{Landed, Outcome, SUBMIT_WAIT, To, landed, machines};
use super::online::Reader;
use super::{Core, Listing, text};
use crate::model::{Response, Sender};

/// One typed command, as the surface names it.
pub(super) struct Command<'a> {
    /// Names this one command: the same each time the surface sends it again.
    pub id: &'a str,
    /// What the person typed to run it (`/agent`).
    pub name: &'a str,
    /// What `Surface::reply` answers it on later.
    pub reply: &'a str,
}

/// What the first word asks for.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Typed<'a> {
    Popup,
    Help,
    /// A session or a project, and the message for it (maybe empty).
    To {
        word: &'a str,
        message: &'a str,
    },
}

/// The command's text, as the person typed it after the command.
pub(super) fn parse(text: &str) -> Typed<'_> {
    let text = text.trim();
    let (word, message) = text.split_once(char::is_whitespace).map_or((text, ""), |(w, m)| (w, m.trim()));
    match word.to_lowercase().as_str() {
        "" | "list" | "ls" => Typed::Popup,
        "help" => Typed::Help,
        _ => Typed::To { word, message },
    }
}

fn usage(name: &str) -> String {
    format!(
        "`{name} <session> <message>`: opens a thread here with your message and wakes that session. \
         Name it by its short ID (`p41`), or with its machine (`<machine>/p41`) when two machines have one.\n\
         `{name} <project> <message>`: opens a thread here and files your message in that project's inbox, \
         where the router picks a session. Name it by its name or its ID.\n\
         `{name} list` (or `ls`): the sessions you can message from here. `{name}` alone does the same.\n\
         `{name} help`: this.\n\
         For example: `{name} p41 check the release notes`, `{name} my-project fix the flaky test`."
    )
}

/// What the person is told about a send to `to` in `#channel`, by how its
/// post went.
struct Answer {
    channel: String,
    /// Where the message goes, once posted.
    said: String,
}

impl Answer {
    /// Never asks for the command again once the post may have gone out: a
    /// command typed again is a new one, and would post and wake twice.
    fn landed(&self, l: &Landed) -> String {
        let ch = &self.channel;
        match l {
            Landed::Posted => format!("Opened a thread in #{ch} with your message, {}.", self.said),
            Landed::NotPosted(why) => format!("Your message could not be posted ({why}), so nothing was sent: send the command again."),
            Landed::MaybeSent { why, wake: Some(w) } => format!(
                "Slack may have posted your message in #{ch} without saying so ({why}), and nobody was woken. Look in #{ch}: if it is there, reply `to: {w}` in its thread; if it isn't, nothing was posted."
            ),
            Landed::MaybeSent { why, wake: None } => format!(
                "Slack may have posted your message in #{ch} without saying so ({why}), and it was not filed. Look in #{ch}: if it isn't there, nothing was posted."
            ),
        }
    }
}

impl Core {
    pub(super) async fn command(
        self: &Arc<Self>,
        cmd: Command<'_>,
        conversation: &str,
        sender: &Sender,
        typed: &str,
        deadline: Instant,
    ) -> Response {
        match parse(typed) {
            Typed::Popup => self.popup(conversation, sender),
            Typed::Help => Response::Private(match self.form_user(conversation, sender) {
                Ok(_) => usage(cmd.name),
                Err(why) => format!("{why}\n\n{}", usage(cmd.name)),
            }),
            Typed::To { word, message } => match self.typed(cmd, conversation, sender, word, message, deadline).await {
                Ok(answer) | Err(answer) => Response::Private(answer),
            },
        }
    }

    /// Sends `message` to the session or the project `word` names, checked
    /// against the newest listing as a form's submission is, and says how the
    /// post went. One still posting at `deadline` is answered on the
    /// command's `reply` once it lands.
    async fn typed(
        self: &Arc<Self>,
        cmd: Command<'_>,
        conversation: &str,
        sender: &Sender,
        word: &str,
        message: &str,
        deadline: Instant,
    ) -> Result<String, String> {
        let name = cmd.name;
        let u = self.form_user(conversation, sender)?;
        let online = self.online(Reader::Project(u.project.as_deref()), SUBMIT_WAIT).await;
        let on = machines(&online);
        let Some(listing) = online.sessions else {
            return Err(format!("Still listing the sessions on {on}: send it again in a moment."));
        };
        let w = text::clean(word);
        let (to, listing, said) = if let Some((_, c)) = listing.resolve(word) {
            let said = format!("for `{}`, which is woken now", self.show(&listing, &c.ref_));
            (To::Session(c.person.clone(), c.ref_.clone()), listing.clone(), said)
        } else if listing.named(word).nth(1).is_some() {
            return Err(self.why_not(&listing, word));
        } else {
            let covered = covered(&listing, u.project.as_deref());
            match projects_named(&listing, &covered, word).as_slice() {
                [p] => {
                    let said = format!(
                        "going to {}'s inbox, where the router picks a session",
                        text::clean(listing.project_label(p))
                    );
                    let only = Arc::new(listing.keep(|_, c| c.project.as_deref() == Some(p.as_str())));
                    (To::Inbox(p.clone()), only, said)
                }
                [] => {
                    self.list_after_miss();
                    return Err(match self.unchecked(&listing, word) {
                        true => format!("{} Send it again in a moment.", self.why_not(&listing, word)),
                        false => format!(
                            "No session or project called `{w}` here.{}{}\n\n{}",
                            self.hint(word),
                            typable_projects(&listing, &covered),
                            usage(name)
                        ),
                    });
                }
                many => {
                    let ids: Vec<String> = many.iter().map(|p| format!("`{}`", text::clean(p))).collect();
                    return Err(format!(
                        "`{w}` is the name of {} projects here: name the one you mean by its ID, {}.",
                        many.len(),
                        ids.join(" or ")
                    ));
                }
            }
        };
        if message.is_empty() {
            return Err(format!("Write the message after `{w}`: `{name} {w} <message>`."));
        }
        let answer = Answer {
            channel: text::clean(u.channel),
            said,
        };
        let accepted = u.accept(conversation, to, message.to_string(), listing);
        match self.post_checked(cmd.id, deadline, async { Ok(accepted) }).await {
            Err((_, error)) => Err(error),
            Ok(Outcome::Landed(l)) => Ok(answer.landed(&l)),
            Ok(Outcome::Posting(posting)) => {
                let (surface, reply) = (self.surface.clone(), cmd.reply.to_string());
                tokio::spawn(async move {
                    let text = answer.landed(&landed(posting).await);
                    if let Err(e) = surface.reply(&reply, &text).await {
                        tracing::warn!("cannot tell a command's sender how its post went: {e:#}");
                    }
                });
                Ok(format!(
                    "Still posting your message in #{ch}: don't send it again. You'll see it in #{ch}, and get word here once Slack says it is posted.",
                    ch = text::clean(u.channel)
                ))
            }
        }
    }
}

/// The projects a channel of `project` can file for: its own, or for a
/// channel with none, every one the sources file for.
fn covered<'a>(listing: &'a Listing, project: Option<&'a str>) -> BTreeSet<&'a str> {
    match project {
        Some(p) => [p].into(),
        None => listing.projects.iter().map(|p| p.id.as_str()).collect(),
    }
}

/// The projects `word` names among `covered`, by ID or by the name people
/// see, ignoring case. An ID names one project, so it wins over another's name.
fn projects_named(listing: &Listing, covered: &BTreeSet<&str>, word: &str) -> Vec<String> {
    if let Some(p) = covered.iter().find(|p| p.eq_ignore_ascii_case(word)) {
        return vec![p.to_string()];
    }
    covered
        .iter()
        .filter(|p| listing.project_label(p).eq_ignore_ascii_case(word))
        .map(|p| p.to_string())
        .collect()
}

/// " Projects here: `a`, `b`.", each by its name, or its ID while no source
/// has said its name or when another shares it; empty with none.
fn typable_projects(listing: &Listing, covered: &BTreeSet<&str>) -> String {
    let labels: Vec<&str> = covered.iter().map(|p| listing.project_label(p)).collect();
    let words: Vec<String> = covered
        .iter()
        .zip(&labels)
        .map(|(p, l)| match labels.iter().filter(|o| o.eq_ignore_ascii_case(l)).count() {
            1 => format!("`{}`", text::clean(l)),
            _ => format!("`{}`", text::clean(p)),
        })
        .collect();
    match words.as_slice() {
        [] => String::new(),
        [one] => format!(" The project here is {one}."),
        many => format!(" Projects here: {}.", many.join(", ")),
    }
}
