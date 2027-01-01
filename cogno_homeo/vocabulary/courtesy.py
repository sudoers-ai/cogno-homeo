"""What people write around what they mean: greetings, thanks, goodbyes, in small groups.

A group is a ``frozenset`` of folded words in ONE language, and a reader takes the ones it wants and adds
its own words. Groups are small because readers differ: whoever strips the opening of a message wants the
greetings and not the thanks, and whoever recognises a bare «thanks» wants the opposite.

**A courtesy is no consent.** :data:`AGREEMENT_PT` is how somebody says they heard («ok», «beleza»). It
does not hold «sim», and nothing that waits for a yes should read it.

What a language has here is what at least two readers share whole. A language with no group for something
(praise in English, say) is not without the words: they are each reader's own.
"""

from __future__ import annotations

__all__ = [
    "AGREEMENT_PT", "GOODBYE_EN", "GOODBYE_ES", "GOODBYE_FORMAL_PT", "GOODBYE_HUGS_PT", "GOODBYE_KISSES_PT",
    "GOODBYE_PT", "GOOD_EN", "GOOD_ES", "GOOD_PT", "GREETING_CASUAL_PT", "GREETING_EN", "GREETING_ES",
    "GREETING_PT", "PRAISE_CASUAL_PT", "PRAISE_PT", "THANKS_CASUAL_PT", "THANKS_EN", "THANKS_ES",
    "THANKS_FORMAL_PT", "THANKS_PLURAL_PT", "THANKS_PT", "TIMES_OF_DAY_PT", "TIME_OF_DAY_EN", "TIME_OF_DAY_ES",
    "TIME_OF_DAY_PT",
]

# ── greeting ─────────────────────────────────────────────────────────────────────────────────

GREETING_PT: "frozenset[str]" = frozenset({"oi", "ola"})
GREETING_CASUAL_PT: "frozenset[str]" = frozenset({"opa", "oie"})
GREETING_EN: "frozenset[str]" = frozenset({"hello", "hi", "hey"})
GREETING_ES: "frozenset[str]" = frozenset({"hola"})

# ── time of day: the word that wishes it, and the time ───────────────────────────────────────

GOOD_PT: "frozenset[str]" = frozenset({"bom", "boa"})
GOOD_EN: "frozenset[str]" = frozenset({"good"})
GOOD_ES: "frozenset[str]" = frozenset({"buenos", "buenas"})
#: Also the words of a time asked for («amanhã à tarde»): a reader of times has them too.
TIME_OF_DAY_PT: "frozenset[str]" = frozenset({"dia", "tarde", "noite"})
TIME_OF_DAY_EN: "frozenset[str]" = frozenset({"morning", "afternoon", "evening"})
TIME_OF_DAY_ES: "frozenset[str]" = frozenset({"dias", "tardes", "noches"})
#: «Boas tardes»: the two together, in the plural.
TIMES_OF_DAY_PT: "frozenset[str]" = frozenset({"bons", "boas", "dias", "tardes", "noites"})

# ── thanks ───────────────────────────────────────────────────────────────────────────────────

THANKS_PT: "frozenset[str]" = frozenset({"obrigado", "obrigada"})
THANKS_PLURAL_PT: "frozenset[str]" = frozenset({"obrigados", "obrigadas"})
THANKS_FORMAL_PT: "frozenset[str]" = frozenset({"grato", "grata"})
THANKS_CASUAL_PT: "frozenset[str]" = frozenset({"valeu", "vlw"})
THANKS_EN: "frozenset[str]" = frozenset({"thank", "thanks"})
THANKS_ES: "frozenset[str]" = frozenset({"gracias"})

# ── goodbye ──────────────────────────────────────────────────────────────────────────────────

GOODBYE_PT: "frozenset[str]" = frozenset({"ate", "tchau"})
GOODBYE_HUGS_PT: "frozenset[str]" = frozenset({"abraco", "abracos"})
GOODBYE_KISSES_PT: "frozenset[str]" = frozenset({"beijo", "beijos"})
GOODBYE_FORMAL_PT: "frozenset[str]" = frozenset({"atenciosamente", "cordialmente"})
GOODBYE_EN: "frozenset[str]" = frozenset({"regards"})
GOODBYE_ES: "frozenset[str]" = frozenset({"saludos"})

# ── agreement, which says «I heard» and never «go ahead» ─────────────────────────────────────

AGREEMENT_PT: "frozenset[str]" = frozenset({"ok", "okay", "certo", "beleza", "blz"})

# ── praise ───────────────────────────────────────────────────────────────────────────────────

PRAISE_PT: "frozenset[str]" = frozenset({"otimo", "otima", "excelente"})
PRAISE_CASUAL_PT: "frozenset[str]" = frozenset({"legal", "perfeito", "show"})
