"""The small words around a person's name: particles, articles and titles.

A particle or an article is a GROUP, a ``frozenset`` in one language, and a reader takes the groups it
wants: whoever looks for the words that join two names wants «de» and not «o», and whoever cuts the words
that say nothing wants both. :data:`PARTICLES` and :data:`ARTICLES` are the same groups by language.

A title is a table, because what it says matters: «Prof.» and «Professora» say one thing, «Prof.» and
«Dra.» two. Only words that are a title for everybody are here. «Seu» is not: before a name it is a title
and before anything else a possessive, and which one it is belongs to whoever reads the sentence.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Mapping

__all__ = [
    "AND_EN", "AND_ES", "AND_PT", "ARTICLES", "A_EN", "A_PLURAL_PT", "A_PT", "IN_PT", "OF_EN", "OF_ES",
    "OF_PT", "PARTICLES", "THE_EN", "THE_ES", "THE_PT", "TITLES",
]

#: «de», alone and joined to an article: Maria DA Silva.
OF_PT: "frozenset[str]" = frozenset({"de", "da", "do", "das", "dos"})
#: «em», alone and joined to a singular article.
IN_PT: "frozenset[str]" = frozenset({"em", "na", "no"})
AND_PT: "frozenset[str]" = frozenset({"e"})
OF_EN: "frozenset[str]" = frozenset({"of"})
AND_EN: "frozenset[str]" = frozenset({"and"})
OF_ES: "frozenset[str]" = frozenset({"de", "del"})
AND_ES: "frozenset[str]" = frozenset({"y"})

#: The definite article.
THE_PT: "frozenset[str]" = frozenset({"o", "a", "os", "as"})
#: The indefinite article in the singular, which is also the number one.
A_PT: "frozenset[str]" = frozenset({"um", "uma"})
A_PLURAL_PT: "frozenset[str]" = frozenset({"uns", "umas"})
THE_EN: "frozenset[str]" = frozenset({"the"})
A_EN: "frozenset[str]" = frozenset({"a", "an"})
#: Without «el», which a reader of names adds by itself: it is also how «él», the pronoun, folds.
THE_ES: "frozenset[str]" = frozenset({"la", "las", "los"})

#: The groups of particles, by language and by what they say.
PARTICLES: "Mapping[str, Mapping[str, frozenset[str]]]" = MappingProxyType({
    "pt": MappingProxyType({"of": OF_PT, "in": IN_PT, "and": AND_PT}),
    "en": MappingProxyType({"of": OF_EN, "and": AND_EN}),
    "es": MappingProxyType({"of": OF_ES, "and": AND_ES}),
})

#: The groups of articles, by language: the definite ones (``the``) and the indefinite ones (``a``).
ARTICLES: "Mapping[str, Mapping[str, frozenset[str]]]" = MappingProxyType({
    "pt": MappingProxyType({"the": THE_PT, "a": A_PT, "a_plural": A_PLURAL_PT}),
    "en": MappingProxyType({"the": THE_EN, "a": A_EN}),
    "es": MappingProxyType({"the": THE_ES}),
})

#: A folded title, and ``(what it says, "m" / "f" / "" for one that does not tell)``. The words are folded
#: as they are written, so «Prof.ª» is ``prof.a``. A final dot is dropped by the reader, except in ``me.``
#: and ``ma.``, which are titles only with it: «Ma» is a name, and «me» a word.
TITLES: "Mapping[str, tuple[str, str]]" = MappingProxyType({
    "prof": ("professor", "m"), "professor": ("professor", "m"), "prof.o": ("professor", "m"),
    "profa": ("professor", "f"), "professora": ("professor", "f"), "prof.a": ("professor", "f"),
    "dr": ("doctor", "m"), "doutor": ("doctor", "m"), "dr.o": ("doctor", "m"),
    "dra": ("doctor", "f"), "doutora": ("doctor", "f"), "dr.a": ("doctor", "f"),
    "phd": ("doctor", ""), "ph.d": ("doctor", ""),
    "mestre": ("master", "m"), "me.": ("master", "m"), "mestra": ("master", "f"), "ma.": ("master", "f"),
    "msc": ("master", ""), "m.sc": ("master", ""), "esp": ("specialist", ""),
    "sr": ("courtesy", "m"), "sra": ("courtesy", "f"), "sr.a": ("courtesy", "f"),
})
