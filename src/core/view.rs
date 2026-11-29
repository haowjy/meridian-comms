//! The view: every agent the owner has running, on every machine the sources
//! reach, grouped by project and group, from the listing the router shares
//! (`online`). Only the owner sees all of it: statuses and names are the
//! owner's agents' own words.
//!
//! It is shown in two places. The owner's own (the Home tab): opening it shows
//! the newest listing and starts a new one when that is over a minute old,
//! Refresh always starts one (or joins the one running), and it is published
//! again whenever the listing changes, by one task, so the newest always wins.
//! A popup the command opens in a channel: the owner sees all their agents
//! there, anyone else who may use the command what they could message from
//! that channel, and Message opens the thread in that channel. It is shown
//! again once when the listing it was opened during lands, and once after
//! each Refresh, which lists again for the owner and takes a listing no older
//! than 15 s for anyone else; nothing is kept for it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{Local, Utc};
use tokio::sync::watch;

use super::online::{By, FRESH, Listed, Need, Reader, Shared, in_project};
use super::{Core, Listing, text};
use crate::model::{Agents, Candidate, FormFor, Response, Sender, View, ViewAgent, ViewAt, ViewGroup, ViewProject};

/// Opening the view lists again when the newest listing is older than this.
/// A listing across machines is several processes on a small machine, and the
/// view is opened often.
const REFRESH_AFTER: Duration = Duration::from_secs(60);
pub(super) const NOT_YOURS: &str = "This shows the owner's agents.";

/// How long a popup waits for the listing that shows it again: the one
/// running and the next, as `listed_after` waits.
const POPUP_WAIT: Duration = Duration::from_secs(75);

/// The owner's publisher, told to publish once more by a send.
#[derive(Default)]
pub(super) struct Publisher(Mutex<Option<watch::Sender<()>>>);

/// Whose view, and where its Message buttons open a thread.
enum Lens<'a> {
    /// The owner's own view: Message opens the thread in a channel of the
    /// session's project.
    Home,
    /// A popup in `conversation`, for someone who may use the command there.
    Here {
        conversation: &'a str,
        project: Option<String>,
        owner: bool,
    },
}

impl Core {
    pub(super) fn is_owner(&self, who: &Sender) -> bool {
        self.cfg.people.get(&self.cfg.owner).is_some_and(|p| p.slack == who.id)
    }

    /// `refresh`: list again whatever the newest listing's age.
    pub(super) fn view(self: &Arc<Self>, viewer: Sender, at: ViewAt, refresh: bool) {
        if let ViewAt::Popup { .. } = at {
            return self.popup_again(viewer, at, refresh);
        }
        if !self.is_owner(&viewer) {
            let surface = self.surface.clone();
            tokio::spawn(async move {
                if let Err(e) = surface.show(&viewer.id, &ViewAt::Home, &View::Note(NOT_YOURS.into())).await {
                    tracing::warn!("cannot show {} the view: {e:#}", viewer.id);
                }
            });
            return;
        }
        let listing = match refresh {
            true => self.listing(Need::YoungerThan(Duration::ZERO), By::ViewRefresh),
            false => self.listing(Need::YoungerThan(REFRESH_AFTER), By::ViewOpen),
        };
        let mut publisher = self.publisher.0.lock().unwrap();
        if let Some(again) = publisher.as_ref() {
            again.send_replace(());
            return;
        }
        let (again, mut asked) = watch::channel(());
        *publisher = Some(again);
        let core = self.clone();
        tokio::spawn(async move {
            let mut listing = listing;
            loop {
                let shared = listing.borrow_and_update().clone();
                asked.borrow_and_update();
                let view = View::Agents(core.agents(&shared, &Lens::Home));
                if let Err(e) = core.surface.show(&viewer.id, &ViewAt::Home, &view).await {
                    tracing::warn!("cannot show the owner the view: {e:#}");
                }
                // Whatever changed while it was published is published next.
                let ended = tokio::select! {
                    r = listing.changed() => r.is_err(),
                    r = asked.changed() => r.is_err(),
                };
                if ended {
                    return;
                }
            }
        });
    }

    /// The popup for `sender` in `conversation`, from the newest listing,
    /// starting one when that is older than `FRESH`.
    pub(super) fn popup(self: &Arc<Self>, conversation: &str, sender: &Sender) -> Response {
        let lens = match self.lens(conversation, sender) {
            Ok(l) => l,
            Err(why) => return Response::Private(why),
        };
        let shared = self.listing(Need::YoungerThan(FRESH), By::Popup).borrow().clone();
        Response::Popup(View::Agents(self.agents(&shared, &lens)))
    }

    /// Shows the popup `at` once more when the listing running lands, after
    /// starting one for the owner's `refresh`; anyone else's takes one no
    /// older than `FRESH`, so a guest can't keep the machines listing. A popup
    /// closed meanwhile can't be shown, which is no error.
    fn popup_again(self: &Arc<Self>, viewer: Sender, at: ViewAt, refresh: bool) {
        let ViewAt::Popup { id, conversation } = &at else { return };
        let (id, conversation) = (id.clone(), conversation.clone());
        let mut listing = match refresh && self.is_owner(&viewer) {
            true => self.listing(Need::YoungerThan(Duration::ZERO), By::ViewRefresh),
            false => self.listing(Need::YoungerThan(FRESH), By::Popup),
        };
        let core = self.clone();
        tokio::spawn(async move {
            let landed = tokio::time::timeout(POPUP_WAIT, listing.wait_for(|s| s.running.is_none())).await;
            let Ok(Ok(shared)) = landed.map(|r| r.map(|s| s.clone())) else {
                return;
            };
            let view = match core.lens(&conversation, &viewer) {
                Ok(lens) => View::Agents(core.agents(&shared, &lens)),
                Err(why) => View::Note(why),
            };
            if let Err(e) = core.surface.show(&viewer.id, &at, &view).await {
                tracing::debug!("popup {id} not shown again (closed, most likely): {e:#}");
            }
        });
    }

    fn lens<'a>(&self, conversation: &'a str, sender: &Sender) -> Result<Lens<'a>, String> {
        let u = self.form_user(conversation, sender)?;
        Ok(Lens::Here {
            conversation,
            project: u.project,
            owner: self.is_owner(sender),
        })
    }

    /// What a view shows for `shared`.
    fn agents(&self, shared: &Shared, lens: &Lens) -> Agents {
        let refreshing = shared.running.is_some();
        let dots = if refreshing { " · refreshing" } else { "" };
        let title = match lens {
            Lens::Here { owner: false, .. } => format!("{}'s agents you can message here", self.cfg.display(&self.cfg.owner)),
            _ => "Your agents".into(),
        };
        let Some(Listed { started, listing }) = &shared.newest else {
            return Agents {
                title,
                status: format!("Listing the agents on every machine{dots}…"),
                refreshing,
                projects: vec![],
                empty: "Nothing listed yet: this fills in when the listing is done.".into(),
            };
        };
        let age = chrono::Duration::from_std(started.elapsed()).unwrap_or_default();
        let when = (Local::now() - age).format("%H:%M");
        let ago = if age.num_seconds() < 60 {
            "just now".to_string()
        } else {
            format!("{} ago", text::duration(age))
        };
        let mut status = vec![format!("as of {when}, {ago}")];
        status.extend(listing.machines.iter().map(|(_, m)| {
            let why = m.why.as_deref().unwrap_or("did not answer");
            match (&m.name, m.ok) {
                (Some(name), true) => format!("{name} ✓"),
                (Some(name), false) => format!("{name} ✗ {why}"),
                (None, _) => why.to_string(),
            }
        }));
        if !listing.failed.is_empty() {
            status.push("a source did not answer".into());
        }
        Agents {
            title,
            status: format!("{}{dots}", status.join(" · ")),
            refreshing,
            projects: self.projects(listing, lens),
            empty: "No agents are running.".into(),
        }
    }

    /// What `lens` shows of the listing, and where its Message opens.
    fn message(&self, c: &Candidate, lens: &Lens) -> Option<FormFor> {
        let conversations = match lens {
            Lens::Home => self.form_conversations(c),
            Lens::Here { conversation, project, .. } => match c.wakeable && in_project(c, project.as_deref()) {
                true => vec![conversation.to_string()],
                false => vec![],
            },
        };
        (!conversations.is_empty()).then(|| FormFor {
            session: c.ref_.clone(),
            conversations,
        })
    }

    /// Candidates and groups by project, then group, across machines: a
    /// project and a group are named the same on every machine. Someone but
    /// the owner sees only the sessions they could message, and no count of
    /// what else runs.
    fn projects(&self, listing: &Listing, lens: &Lens) -> Vec<ViewProject> {
        #[derive(Default)]
        struct Place {
            agents: Vec<ViewAgent>,
            others: u32,
        }
        let now = Utc::now();
        let owner = !matches!(lens, Lens::Here { owner: false, .. });
        let mut places: BTreeMap<Option<&str>, BTreeMap<Option<&str>, Place>> = BTreeMap::new();
        let reader = match lens {
            Lens::Here { owner: false, project, .. } => Reader::Project(project.as_deref()),
            _ => {
                for g in &listing.groups {
                    let place = places.entry(Some(&g.project)).or_default().entry(g.group.as_deref()).or_default();
                    place.others += g.others;
                }
                Reader::View
            }
        };
        let shown = self.reach(listing, reader);
        for (_, c) in &shown.candidates {
            let message = self.message(c, lens);
            let place = places
                .entry(c.project.as_deref())
                .or_default()
                .entry(c.group.as_deref())
                .or_default();
            place.agents.push(ViewAgent {
                line: text::option_label(&self.show(listing, &c.ref_), c, now, owner),
                message,
            });
        }
        let named: BTreeMap<Option<&str>, &str> = places
            .keys()
            .map(|p| (*p, p.map_or("No project", |p| listing.project_label(p))))
            .collect();
        // Two projects whose folders share a name: each says its ID too.
        let mut uses: BTreeMap<&str, usize> = BTreeMap::new();
        for l in named.values() {
            *uses.entry(l).or_default() += 1;
        }
        let mut projects: Vec<ViewProject> = places
            .into_iter()
            .map(|(project, groups)| {
                let label = match (named[&project], project) {
                    (l, Some(id)) if uses[l] > 1 && l != id => format!("{l} ({id})"),
                    (l, _) => l.to_string(),
                };
                // What runs in no group goes last.
                let (named, none): (Vec<_>, Vec<_>) = groups.into_iter().partition(|(g, _)| g.is_some());
                let groups = named
                    .into_iter()
                    .chain(none)
                    .map(|(group, p)| ViewGroup {
                        label: group.unwrap_or("No group").to_string(),
                        agents: p.agents,
                        others: match p.others {
                            0 => None,
                            1 => Some("1 other session running".into()),
                            n => Some(format!("{n} other sessions running")),
                        },
                    })
                    .collect();
                ViewProject { label, groups }
            })
            .collect();
        projects.sort_by(|a, b| a.label.cmp(&b.label));
        projects
    }
}
