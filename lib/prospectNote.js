// A note a team member asks Max to leave on a sales prospect. Pure: the GHL
// call and the portal read live in index.js.
//
// Why: on 2026-10-09 a closer wrote "pon en notas, es una empresa familiar..."
// and Max tried to write revops_prospects.notes through update_portal_record,
// which is not on the write whitelist. He answered that he could not and told
// the closer to add it by hand in GHL (found in the 90-day read of
// agent_activity, 2026-12-09).
//
// Where the note goes: the GHL contact. Sales prospects live in GHL, it is
// where the closer and the setter read a contact's history, and Max already
// writes notes there (REVI notes, won hand-offs, open-deal follow-ups). The
// portal's revops_prospects.notes is not a place the sales team looks.

const MAX_NOTE_CHARS = 2000;

// The text to save, or null when there is nothing to save.
function cleanNote(text) {
  const note = String(text == null ? '' : text).replace(/\r\n/g, '\n').trim();
  if (!note) return null;
  return note.length > MAX_NOTE_CHARS ? `${note.slice(0, MAX_NOTE_CHARS - 1).trimEnd()}…` : note;
}

// "9 dic 2026" in Costa Rica time.
function crDay(when) {
  const d = when instanceof Date ? when : new Date(when);
  if (Number.isNaN(d.getTime())) return '';
  return d.toLocaleDateString('es-CR', { timeZone: 'America/Costa_Rica', day: 'numeric', month: 'short', year: 'numeric' }).replace(/\./g, '');
}

// What lands on the GHL contact: who said it, through whom, when, then the note as written.
function buildNoteBody({ author, note, when = new Date() }) {
  const who = String(author || '').trim() || 'el equipo';
  const day = crDay(when);
  return `Nota de ${who} vía Max${day ? ` (${day})` : ''}:\n\n${note}`;
}

// Which prospect the person means. rows: the portal's matches, newest call first.
//   { match }      exactly one, or one whose email is the fragment itself
//   { ambiguous }  several: ask which
//   { none }
function pickProspect(rows, fragment) {
  const list = Array.isArray(rows) ? rows : [];
  if (!list.length) return { none: true };
  if (list.length === 1) return { match: list[0] };
  const frag = String(fragment || '').trim().toLowerCase();
  const exact = list.filter(r => String(r.email || '').toLowerCase() === frag || String(r.full_name || '').trim().toLowerCase() === frag);
  if (exact.length === 1) return { match: exact[0] };
  return { ambiguous: list };
}

// One line per candidate, for the "which one?" answer.
function describeProspect(r) {
  const parts = [r.full_name || '(no name)'];
  if (r.company) parts.push(r.company);
  parts.push(r.email || 'no email');
  if (r.last_call) parts.push(`last call ${crDay(r.last_call)}`);
  return parts.join(' | ');
}

module.exports = { MAX_NOTE_CHARS, cleanNote, crDay, buildNoteBody, pickProspect, describeProspect };
