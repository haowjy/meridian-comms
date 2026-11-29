//! The words the daemon posts and prints. Text is the base form of everything:
//! a surface without menus or buttons loses only those.

use chrono::{DateTime, Local, Utc};
use unicode_general_category::{GeneralCategory, get_general_category};

use crate::model::{Activity, ActivityState, Candidate};

/// Text from a source (labels, models, groups) goes into posts: drop what a
/// surface could read as markup or a link.
pub fn clean(s: &str) -> String {
    s.chars()
        .map(|c| if matches!(c, '<' | '>' | '&' | '`' | '\n' | '\r') { ' ' } else { c })
        .collect()
}

const QUESTION_CHARS: usize = 300;

/// The start of `s`, at most `bytes` long, cut between characters.
pub fn head(s: &str, bytes: usize) -> &str {
    let end = (0..=s.len().min(bytes)).rev().find(|i| s.is_char_boundary(*i)).unwrap_or(0);
    &s[..end]
}

/// A question the router's second step wrote, cut down to one short line of
/// plain characters before it is posted: line breaks become spaces, control
/// and format characters (the bidirectional controls among them) go, runs of
/// spaces collapse, and the first 300 code points are kept. The surface
/// escapes its own markup.
pub fn question(s: &str) -> String {
    let flat: String = s
        .chars()
        .map(|c| {
            if matches!(c, '\r' | '\n' | '\u{b}' | '\u{c}' | '\u{85}' | '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                c
            }
        })
        .filter(|c| !matches!(get_general_category(*c), GeneralCategory::Control | GeneralCategory::Format))
        .collect();
    let words: Vec<&str> = flat.split(' ').filter(|w| !w.is_empty()).collect();
    words.join(" ").chars().take(QUESTION_CHARS).collect()
}

pub fn duration(d: chrono::Duration) -> String {
    let mins = d.num_minutes().max(0);
    if mins < 120 {
        format!("{mins} m")
    } else {
        format!("{} h", (mins + 30) / 60)
    }
}

/// `to_owner`: said to the owner alone, the person a waiting session waits on.
pub fn activity(a: Option<&Activity>, now: DateTime<Utc>, to_owner: bool) -> String {
    let Some(a) = a else { return "activity unknown".into() };
    match a.state {
        ActivityState::Working => "working".into(),
        ActivityState::Waiting if to_owner => "waiting on you".into(),
        ActivityState::Waiting => "waiting for an answer".into(),
        ActivityState::Idle => {
            let idle = a
                .since
                .map(|s| format!("idle {}", duration(now - s)))
                .unwrap_or_else(|| "idle".into());
            match a.warm_until {
                Some(w) if w > now => format!("{idle}, warm {} more", duration(w - now)),
                Some(_) => format!("cold, {idle}"),
                None => idle,
            }
        }
    }
}

/// Why a candidate was skipped, for a candidate the source listed.
pub fn cold_reason(c: &Candidate, now: DateTime<Utc>) -> String {
    let a = c.activity.as_ref();
    let since = a
        .and_then(|a| a.since)
        .map(|s| format!("idle {}, ", duration(now - s)))
        .unwrap_or_default();
    let cold_at = a
        .and_then(|a| a.warm_until)
        .map(|w| w.with_timezone(&Local).format("%H:%M").to_string())
        .unwrap_or_default();
    format!("cold ({since}cache cold since {cold_at})")
}

/// One line per candidate, after `head`: for the picker, how people see it;
/// for `list`, the ref and short ID an agent passes back.
pub fn candidate_line(head: &str, c: &Candidate, now: DateTime<Utc>) -> String {
    let facts: Vec<String> = [c.label.as_deref(), c.model.as_deref(), c.group.as_deref()]
        .into_iter()
        .flatten()
        .map(clean)
        .chain([activity(c.activity.as_ref(), now, false)])
        .collect();
    format!("{head} {}", facts.join(" · "))
}

/// An option in a menu: how the session is shown, label, model and
/// activity, `to_owner` as `activity` takes it. A surface cuts it to fit.
pub fn option_label(shown: &str, c: &Candidate, now: DateTime<Utc>, to_owner: bool) -> String {
    let facts: Vec<String> = [c.label.as_deref(), c.model.as_deref()]
        .into_iter()
        .flatten()
        .map(clean)
        .chain([activity(c.activity.as_ref(), now, to_owner)])
        .collect();
    format!("{shown} · {}", facts.join(" · "))
}
