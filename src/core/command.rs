//! The command a person types (on Slack, `/agent`): its first word says what
//! it does. A session or a project with a message sends the message the way
//! the form does (`form.rs`); `list` opens the popup of sessions; `help` says
//! how. A word that is none of these is an error: it is never guessed into an
//! inbox.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use super::form::{SUBMIT_WAIT, To, machines};
use super::online::Reader;
use super::{Core, Listing, text};
use crate::model::{Response, Sender};

/// What the first word asks for.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Typed<'a> {
    Popup,
    Form,
    Help,
    /// A session or a project, and the message for it (maybe empty).
    To {
        word: &'a str,
        message: &'a str,
    },
}

/// Whether the command alone opens the form; else the popup, as `list` does.
const BARE_OPENS_FORM: bool = false;

/// The command's text, as the person typed it after the command.
pub(super) fn parse(text: &str) -> Typed<'_> {
    let text = text.trim();
    let (word, message) = text.split_once(char::is_whitespace).map_or((text, ""), |(w, m)| (w, m.trim()));
    match word.to_lowercase().as_str() {
        "" if BARE_OPENS_FORM => Typed::Form,
        "" => Typed::Popup,
        "list" | "ls" => Typed::Popup,
        "help" => Typed::Help,
        _ => Typed::To { word, message },
    }
}

pub(super) fn usage() -> String {
    let bare = match BARE_OPENS_FORM {
        true => "`/agent` alone opens the form.",
        false => "`/agent` alone does the same.",
    };
    format!(
        "`/agent <session> <message>`: opens a thread here with your message and wakes that session. \
         Name it by its short ID (`p41`), or with its machine (`<machine>/p41`) when two machines have one.\n\
         `/agent <project> <message>`: opens a thread here and files your message in that project's inbox, \
         where the router picks a session. Name it by its name or its ID.\n\
         `/agent list` (or `ls`): the sessions you can message from here. {bare}\n\
         `/agent help`: this.\n\
         For example: `/agent p41 check the release notes`, `/agent my-project fix the flaky test`."
    )
}

impl Core {
    pub(super) async fn command(
        self: &Arc<Self>,
        id: &str,
        conversation: &str,
        sender: &Sender,
        typed: &str,
        deadline: Instant,
    ) -> Response {
        match parse(typed) {
            Typed::Form => self.form(&[conversation.to_string()], sender, None).await,
            Typed::Popup => self.popup(conversation, sender),
            Typed::Help => match self.form_user(conversation, sender) {
                Ok(_) => Response::Private(usage()),
                Err(why) => Response::Private(why),
            },
            Typed::To { word, message } => match self.typed(id, conversation, sender, word, message, deadline).await {
                Ok(answer) | Err(answer) => Response::Private(answer),
            },
        }
    }

    /// Sends `message` to the session or the project `word` names, checked
    /// against the newest listing as a form's submission is, and says where
    /// the thread opened.
    async fn typed(
        self: &Arc<Self>,
        id: &str,
        conversation: &str,
        sender: &Sender,
        word: &str,
        message: &str,
        deadline: Instant,
    ) -> Result<String, String> {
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
            match projects_named(&listing, u.project.as_deref(), word).as_slice() {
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
                        false => format!("No session or project called `{w}` here.{}\n\n{}", self.hint(word), usage()),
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
            return Err(format!("Write the message after `{w}`: `/agent {w} <message>`."));
        }
        let Some(ch) = self.cfg.channel(conversation) else {
            return Err("This channel isn't set up for meridian-comms.".into());
        };
        let answer = format!("Opened a thread in #{} with your message, {said}.", text::clean(&ch.name));
        let accepted = u.accept(conversation, to, message.to_string(), listing);
        match self.post_checked(id, deadline, async { Ok(accepted) }).await {
            Ok(()) => Ok(answer),
            Err((_, error)) => Err(error),
        }
    }
}

/// The projects `word` names, by ID or by the name people see, ignoring case,
/// among those a channel of `project` covers: its own, or for a channel with
/// none, every project with a session the listing could message. An ID names
/// one project, so it wins over another's name.
fn projects_named(listing: &Listing, project: Option<&str>, word: &str) -> Vec<String> {
    let covered: BTreeSet<&str> = match project {
        Some(p) => [p].into(),
        None => listing.candidates.iter().filter_map(|(_, c)| c.project.as_deref()).collect(),
    };
    if let Some(p) = covered.iter().find(|p| p.eq_ignore_ascii_case(word)) {
        return vec![p.to_string()];
    }
    covered
        .into_iter()
        .filter(|p| listing.project_label(p).eq_ignore_ascii_case(word))
        .map(String::from)
        .collect()
}
