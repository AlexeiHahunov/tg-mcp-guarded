"""Project reaction metadata from an already fetched Telegram message."""

from telethon.tl.types import ReactionCustomEmoji, ReactionEmoji, ReactionPaid


def extract_own_reactions(reactions):
    """Return selected TL reactions, or None when Telegram omits account state."""
    if reactions is None:
        return []
    if getattr(reactions, "min", False):
        return None
    return [item.reaction for item in reactions.results if item.chosen_order is not None]


def reaction_fields(reactions) -> dict:
    selected = extract_own_reactions(reactions)
    complete = selected is not None and all(
        isinstance(reaction, (ReactionEmoji, ReactionCustomEmoji, ReactionPaid))
        for reaction in selected
    )
    summary = []
    results = reactions.results if reactions is not None else ()
    for item in results:
        reaction = item.reaction
        entry = {
            "count": item.count,
            "chosen": item.chosen_order is not None if complete else None,
        }
        if isinstance(reaction, ReactionEmoji):
            entry.update(kind="emoji", emoji=reaction.emoticon)
        elif isinstance(reaction, ReactionCustomEmoji):
            entry.update(kind="custom_emoji", custom_emoji_id=reaction.document_id)
        elif isinstance(reaction, ReactionPaid):
            entry["kind"] = "paid"
        else:
            entry["kind"] = "unknown"
        summary.append(entry)
    return {
        "own_reactions": [
            item.emoticon for item in selected if isinstance(item, ReactionEmoji)
        ] if complete else None,
        "own_custom_emoji_ids": [
            item.document_id for item in selected if isinstance(item, ReactionCustomEmoji)
        ] if complete else None,
        "reactions_summary": summary,
        "reactions_complete": complete,
    }
