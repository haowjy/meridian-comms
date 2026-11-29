//! The form: a person opens it in a channel, chooses one session and writes a
//! message, and sending it opens a thread there with the message, delivered as
//! that person's choice of the session. The typed command sends the same way
//! (`command.rs`). Every answer here is due within the surface's few seconds,
//! so it reads only the newest listing (`online`); what may take longer (the
//! wake, the filing) runs after the answer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::Utc;
use tokio::sync::{mpsc, watch};

use super::command::Command;
use super::deliver::{How, Incoming};
use super::online::{By, Need, Online, Reader};
use super::{Core, Listing, filing, text};
use crate::config::AgentMark;
use crate::model::{
    FailKind, Failure, Form, FormConversation, FormField, Interacted, Interaction, MenuGroup, MenuOption, PostRequest, Posted, Response,
    Sender,
};
use crate::state::{Pending, Pick, ThreadState};

/// How long an answer may take inside the daemon; the surface's own limit is
/// a little longer.
const ANSWER: Duration = Duration::from_millis(2200);
/// How long a submission waits for a listing, leaving the rest of `ANSWER`
/// for the post.
pub(super) const SUBMIT_WAIT: Duration = Duration::from_millis(1200);
/// How long a sent form is remembered: a surface sends a form again only
/// while it is still open.
const SENT_KEEP: Duration = Duration::from_secs(3600);

/// How a post goes, once its task knows. A task that ends without saying
/// is `MaybeSent`.
pub(super) type Posting = watch::Receiver<Option<Landed>>;

/// Forms and commands already sent, by ID, with how each one's post went. One
/// sent again, because the answer to the first send was lost or late, is
/// answered from here and never posted or woken twice.
#[derive(Default)]
pub(super) struct Sent(Mutex<HashMap<String, (Instant, Posting)>>);

/// How a post went.
#[derive(Clone)]
pub(super) enum Landed {
    /// Posted: the wake or the filing runs now.
    Posted,
    /// Known not to have gone out, and forgotten: sending again posts again.
    NotPosted(String),
    /// May have gone out without the surface saying so (`why`), and nobody
    /// was woken and nothing filed. Remembered, so sending again posts
    /// nothing. `wake`: what to reply `to:` with in its thread, for a session.
    MaybeSent { why: String, wake: Option<String> },
}

/// What a checked send's post did by the answer's deadline.
pub(super) enum Outcome {
    Landed(Landed),
    /// Still posting: how it goes comes on this.
    Posting(Posting),
}

/// Who may use the form and the command, where.
pub(super) struct User<'a> {
    pub person: &'a String,
    pub agent: AgentMark,
    /// The channel's name and project.
    pub channel: &'a str,
    pub project: Option<String>,
}

pub(super) const NOT_SET_UP: &str = "This channel isn't set up for meridian-comms: use one of its channels.";

/// Where a checked message goes once it is posted.
pub(super) enum To {
    /// Delivered as the person's choice of this session: its person and ref.
    Session(String, String),
    /// Filed in this project's inbox, as a message nobody was woken for.
    Inbox(String),
}

/// What a checked submission delivers.
pub(super) struct Accepted {
    pub conversation: String,
    pub person: String,
    pub agent: AgentMark,
    /// The channel's project.
    pub project: Option<String>,
    pub to: To,
    pub body: String,
    /// The listing the choice was checked against, which the delivery uses.
    pub listing: Arc<Listing>,
}

impl Core {
    /// Answers each interaction in its own task, so none waits behind another
    /// or behind the event stream's recovery.
    pub async fn serve_interactions(self: Arc<Self>, mut rx: mpsc::Receiver<Interacted>) {
        while let Some((i, reply)) = rx.recv().await {
            let core = self.clone();
            tokio::spawn(async move {
                let _ = reply.send(core.interact(i).await);
            });
        }
    }

    async fn interact(self: &Arc<Self>, i: Interaction) -> Response {
        let deadline = Instant::now() + ANSWER;
        match i {
            Interaction::Command {
                id,
                name,
                conversation,
                sender,
                text,
                reply,
            } => {
                let c = Command {
                    id: &id,
                    name: &name,
                    reply: &reply,
                };
                self.command(c, &conversation, &sender, &text, deadline).await
            }
            // Checked as the form is: the person, the channel, and a session
            // they could message from it.
            Interaction::ViewMessage { sender, to } => self.form(&to.conversations, &sender, Some(to.session)).await,
            Interaction::Suggest {
                conversation,
                sender,
                query,
            } => match self.form_user(&conversation, &sender) {
                Err(why) => Response::Options {
                    groups: vec![],
                    note: Some(why),
                },
                Ok(u) => {
                    let online = self
                        .online(Reader::Project(u.project.as_deref()), ANSWER - Duration::from_millis(200))
                        .await;
                    self.options(&online, &query)
                }
            },
            Interaction::Submit {
                form,
                conversation,
                sender,
                session,
                text,
            } => match self.submit(&form, &conversation, &sender, session, text, deadline).await {
                Ok(()) => Response::Done,
                Err((field, error)) => Response::Invalid { field, error },
            },
        }
    }

    /// The form for one of `conversations`: those that are configured and
    /// share the first one's project. The person's errors go to them alone.
    pub(super) async fn form(self: &Arc<Self>, conversations: &[String], sender: &Sender, session: Option<String>) -> Response {
        let Some(first) = conversations.iter().find(|c| self.cfg.channel(c).is_some()) else {
            return Response::Private(NOT_SET_UP.into());
        };
        let u = match self.form_user(first, sender) {
            Ok(u) => u,
            Err(why) => return Response::Private(why),
        };
        let conversations = conversations
            .iter()
            .filter_map(|c| {
                let ch = self.cfg.channel(c).filter(|ch| ch.project == u.project)?;
                Some(FormConversation {
                    id: c.clone(),
                    name: ch.name.clone(),
                })
            })
            .collect();
        let online = self.online(Reader::Project(u.project.as_deref()), Duration::ZERO).await;
        // Shown as the newest listing shows it, if this person could message it here.
        let chosen = session.map(|r| {
            let found = online.sessions.as_ref().and_then(|l| Some((l, l.find(&r)?.1.clone())));
            MenuOption {
                label: found.map_or_else(
                    || text::clean(&r),
                    |(l, c)| text::option_label(&self.show(l, &c.ref_), &c, Utc::now(), false),
                ),
                value: r,
            }
        });
        Response::Form(Form {
            session: chosen,
            conversations,
            note: where_(&online),
        })
    }

    /// A form is for a configured channel and a person in the directory who
    /// is not an agent's account; the error says so to whoever asked.
    pub(super) fn form_user(&self, conversation: &str, sender: &Sender) -> Result<User<'_>, String> {
        let Some(ch) = self.cfg.channel(conversation) else {
            return Err(NOT_SET_UP.into());
        };
        match self.cfg.person_by_slack(&sender.id) {
            Some((person, p)) if p.agent != AgentMark::Always => Ok(User {
                person,
                agent: p.agent,
                channel: &ch.name,
                project: ch.project.clone(),
            }),
            _ => Err("Only people in meridian-comms' directory can hand a message to a session.".into()),
        }
    }

    /// The session field's options for `query`: the picker's menu, keeping
    /// the options whose label or ref holds it.
    fn options(&self, online: &Online, query: &str) -> Response {
        let on = machines(online);
        let Some(listing) = &online.sessions else {
            return Response::Options {
                groups: vec![],
                note: Some(format!("Still listing the sessions on {on}: type to look again")),
            };
        };
        let q = query.trim().to_lowercase();
        let groups: Vec<MenuGroup> = self
            .menu(&self.cfg.owner, listing)
            .map(|m| m.groups)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|mut g| {
                g.options
                    .retain(|o| o.label.to_lowercase().contains(&q) || o.value.to_lowercase().contains(&q));
                (!g.options.is_empty()).then_some(g)
            })
            .collect();
        let note = groups.is_empty().then(|| {
            if !listing.failed.is_empty() {
                format!("The sessions on {on} could not all be listed: try again")
            } else if listing.for_person(&self.cfg.owner).next().is_none() {
                format!("No sessions are running on {on}")
            } else {
                format!("No session on {on} matches that")
            }
        });
        Response::Options { groups, note }
    }

    /// Checks a first send against the newest listing, then posts the message
    /// and answers with how the post went; the wake runs after the answer. A
    /// form sent again gets the first send's answer.
    async fn submit(
        self: &Arc<Self>,
        form: &str,
        conversation: &str,
        sender: &Sender,
        session: Option<String>,
        body: String,
        deadline: Instant,
    ) -> Result<(), (FormField, String)> {
        let outcome = self
            .post_checked(form, deadline, self.check(conversation, sender, session, body))
            .await?;
        let bad = |e: String| Err((FormField::Session, e));
        match outcome {
            Outcome::Landed(Landed::Posted) => Ok(()),
            Outcome::Landed(Landed::NotPosted(why)) => bad(format!("The message could not be posted ({why}). Send again.")),
            // Sending this form again gets this answer again: only a new form posts.
            Outcome::Landed(Landed::MaybeSent { why, wake }) => bad(match wake {
                Some(w) => format!(
                    "Slack may have posted the message without saying so ({why}), and nobody was woken. Look in the channel: if it is there, reply `to: {w}` in its thread; if not, send it from a new form."
                ),
                None => format!(
                    "Slack may have posted the message without saying so ({why}), and nobody was woken. Look in the channel before you send it from a new form."
                ),
            }),
            Outcome::Posting(_) => bad("Still posting the message: wait a moment, then send again.".into()),
        }
    }

    /// Posts what `check` accepts and says how the post went by `deadline`;
    /// the wake or the filing runs after. `id` sent again gets the first
    /// send's outcome, and `check` is not run again. An error is `check`'s:
    /// nothing was posted.
    pub(super) async fn post_checked(
        self: &Arc<Self>,
        id: &str,
        deadline: Instant,
        check: impl Future<Output = Result<Accepted, (FormField, String)>>,
    ) -> Result<Outcome, (FormField, String)> {
        let sent = self.forms.0.lock().unwrap().get(id).map(|(_, o)| o.clone());
        let posting = match sent {
            Some(o) => o,
            None => {
                let accepted = check.await?;
                let mut forms = self.forms.0.lock().unwrap();
                forms.retain(|_, (at, _)| at.elapsed() < SENT_KEEP);
                match forms.get(id) {
                    // Sent again while this send was being checked.
                    Some((_, o)) => o.clone(),
                    None => {
                        let (tx, rx) = watch::channel(None);
                        forms.insert(id.to_string(), (Instant::now(), rx.clone()));
                        let (core, id) = (self.clone(), id.to_string());
                        tokio::spawn(async move { core.open_thread(&id, accepted, tx).await });
                        rx
                    }
                }
            }
        };
        Ok(match tokio::time::timeout_at(deadline.into(), landed(posting.clone())).await {
            Ok(l) => Outcome::Landed(l),
            Err(_) => Outcome::Posting(posting),
        })
    }

    /// A send that may be posted: a channel and person that may use the form,
    /// a message, and a session the newest listing has.
    async fn check(
        self: &Arc<Self>,
        conversation: &str,
        sender: &Sender,
        session: Option<String>,
        body: String,
    ) -> Result<Accepted, (FormField, String)> {
        let bad = |e: String| (FormField::Session, e);
        if conversation.is_empty() {
            return Err((FormField::Conversation, "Choose a channel.".into()));
        }
        let u = self.form_user(conversation, sender).map_err(|e| (FormField::Conversation, e))?;
        let body = body.trim().to_string();
        if body.is_empty() {
            return Err((FormField::Text, "Write the message.".into()));
        }
        let Some(r) = session else {
            return Err(bad("Choose a session.".into()));
        };
        let online = self.online(Reader::Project(u.project.as_deref()), SUBMIT_WAIT).await;
        let on = machines(&online);
        let Some(listing) = online.sessions else {
            return Err(bad(format!("Still listing the sessions on {on}: send again in a moment.")));
        };
        let Some((_, c)) = listing.resolve(&r) else {
            self.list_after_miss();
            let shown = self.show(&listing, &r);
            return Err(bad(if self.unchecked(&listing, &r) {
                format!("{} Send again in a moment.", self.why_not(&listing, &r))
            } else {
                format!("`{shown}` isn't among the sessions running on {on}: send again in a moment, or choose another.")
            }));
        };
        let to = To::Session(c.person.clone(), c.ref_.clone());
        Ok(u.accept(conversation, to, body, listing.clone()))
    }

    /// The form and the command answer from the newest listing alone: a
    /// session that started since is in the next, which starts now.
    pub(super) fn list_after_miss(self: &Arc<Self>) {
        drop(self.listing(Need::StartedAfter(Instant::now()), By::Form));
    }

    /// Posts the message for its person as a new thread, says on `posted` how
    /// that went, and delivers it as the person's choice of the session, the
    /// way a `to:` line opening a thread is, or files it. A post known not to
    /// have gone out forgets `key`, so sending it again posts again; one that
    /// may have gone out keeps it.
    async fn open_thread(&self, key: &str, a: Accepted, posted: watch::Sender<Option<Landed>>) {
        let Accepted {
            conversation,
            person,
            agent,
            project,
            to,
            body,
            listing,
        } = a;
        let req = PostRequest {
            conversation: conversation.clone(),
            thread: None,
            text: body.clone(),
            menu: None,
            plain: true,
            by: Some(self.cfg.display(&person)),
        };
        let id = match self.surface.post(req).await {
            Ok(Posted { id }) => {
                posted.send_replace(Some(Landed::Posted));
                id
            }
            Err(e) => {
                tracing::error!("form message in {conversation}: cannot post: {e:#}");
                let why = text::clean(&format!("{e:#}"));
                let landed = match Failure::kind_of(&e) {
                    FailKind::MaybeSent => Landed::MaybeSent {
                        why,
                        wake: match &to {
                            To::Session(_, r) => Some(text::clean(listing.find(r).map_or(r.as_str(), |(_, c)| listing.typable(c)))),
                            To::Inbox(_) => None,
                        },
                    },
                    _ => {
                        self.forms.0.lock().unwrap().remove(key);
                        Landed::NotPosted(why)
                    }
                };
                posted.send_replace(Some(landed));
                return;
            }
        };
        let delivered = match to {
            To::Session(for_person, r) => {
                self.deliver_form(&conversation, &id, &person, agent, project, (for_person, r), body, &listing)
                    .await
            }
            To::Inbox(inbox) => self.file_form(&conversation, &id, &person, (project, &inbox), body, &listing).await,
        };
        if let Err(e) = delivered {
            tracing::error!("form message {conversation}/{id}: {e:#}");
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn deliver_form(
        &self,
        conversation: &str,
        id: &str,
        person: &str,
        agent: AgentMark,
        project: Option<String>,
        (for_person, r): (String, String),
        body: String,
        listing: &Listing,
    ) -> Result<()> {
        let (_guard, mut st, inc) = self.thread_for(conversation, id, person, body).await?;
        let owner = self.cfg.owner.clone();
        tracing::info!("{person} chose `{r}` with the form in {conversation}/{id}");
        let picks = [(for_person, Pick::Refs(vec![r]))];
        let how = How {
            author: None,
            agent_like: agent != AgentMark::No,
            pointer: false,
            chooser: person,
        };
        // Against the listing the choice was checked with: listing again would
        // leave the post unwoken for seconds. A session that ended since fails
        // its wake and is named as left out.
        let out = self.deliver(&mut st, &picks, listing, &inc, how).await;
        if out.woken.is_empty() {
            st.explained = true;
            let text = self.explain(&owner, project.as_deref(), listing, &[], None, &out.left_out, true);
            let menu = self.menu(&owner, listing);
            self.say_with(conversation, id, text, menu).await;
        } else if let Err(e) = self.surface.acknowledge(conversation, id).await {
            tracing::warn!("acknowledging {id} failed: {e:#}");
        }
        self.store.save_thread(&st)
    }

    /// The thread a posted message opened, locked and saved with its author
    /// before anything is woken or filed, as `send` does: a reply that arrives
    /// meanwhile waits its turn, and `read` names the author.
    async fn thread_for(
        &self,
        conversation: &str,
        id: &str,
        person: &str,
        body: String,
    ) -> Result<(tokio::sync::OwnedMutexGuard<()>, ThreadState, Incoming)> {
        let guard = self.lock(conversation, id).await;
        let mut st = self
            .store
            .load_thread(conversation, id)?
            .unwrap_or_else(|| ThreadState::new(conversation, id));
        st.authors.insert(id.to_string(), person.to_string());
        self.store.save_thread(&st)?;
        let inc = Incoming {
            conversation: conversation.into(),
            thread: id.into(),
            link: self.surface.link(conversation, id, id),
            id: id.into(),
            from: self.cfg.display(person),
            sent: Utc::now(),
            text: body,
        };
        Ok((guard, st, inc))
    }

    /// Files the message in `project`'s inbox, as a message the rule woke
    /// nobody for, and posts the picker for the project's sessions under it.
    /// In a channel with no project of its own (`channel`), the thread keeps
    /// `project` for its later messages.
    async fn file_form(
        &self,
        conversation: &str,
        id: &str,
        person: &str,
        (channel, project): (Option<String>, &str),
        body: String,
        listing: &Listing,
    ) -> Result<()> {
        let (_guard, mut st, inc) = self.thread_for(conversation, id, person, body).await?;
        if channel.is_none() {
            st.project = Some(project.to_string());
        }
        let owner = self.cfg.owner.clone();
        tracing::info!("{person} filed {conversation}/{id} for project {project} with the command");
        st.pending = Some(Pending {
            message: id.to_string(),
            picks: [(owner.clone(), Pick::Rule)].into_iter().collect(),
        });
        self.file(&mut st, &inc, person, Some(project)).await;
        st.explained = true;
        let text = self.explain(&owner, Some(project), listing, &[], filing::note(&st).as_deref(), &[], true);
        let menu = self.menu(&owner, listing);
        let post = self.say_with(conversation, id, text, menu).await;
        filing::posted(&mut st, post);
        self.store.save_thread(&st)
    }
}

impl User<'_> {
    pub(super) fn accept(&self, conversation: &str, to: To, body: String, listing: Arc<Listing>) -> Accepted {
        Accepted {
            conversation: conversation.to_string(),
            person: self.person.clone(),
            agent: self.agent,
            project: self.project.clone(),
            to,
            body,
            listing,
        }
    }
}

/// "this-machine", or "a, b": the machines a listing covers.
pub(super) fn machines(online: &Online) -> String {
    match online.machines.as_slice() {
        [] => "no machine (no source is configured)".into(),
        m => m.iter().map(|m| text::clean(m)).collect::<Vec<_>>().join(", "),
    }
}

/// The form's line saying where its sessions are.
fn where_(online: &Online) -> String {
    let on = machines(online);
    match &online.sessions {
        Some(l) if l.failed.is_empty() && l.candidates.is_empty() => format!("No sessions are running on {on}."),
        _ => format!("Sessions on {on}. Sending opens a thread and wakes the one you choose."),
    }
}

/// How the post `posting` watches went, once it has gone. A post's task that
/// ended without saying may have posted.
pub(super) async fn landed(mut posting: Posting) -> Landed {
    match posting.wait_for(Option::is_some).await {
        Ok(l) => l.clone().expect("waited for it"),
        Err(_) => Landed::MaybeSent {
            why: "the daemon's post failed".into(),
            wake: None,
        },
    }
}
