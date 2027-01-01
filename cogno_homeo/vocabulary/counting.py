"""The numbers in words, 0 to 59: what an hour, a minute, an age or a small quantity is said with.

Whether a word is a number in a given sentence is a question for whoever reads the sentence: «um» and
«una» are also articles, and «once» is eleven in Spanish and no number at all in English. That is why the
table is by language, and why nobody should read a text with the three at once.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Mapping

__all__ = ["NUMBER_WORDS"]


def _table(units: "Mapping[str, int]", tens: "Mapping[str, int]", joined_by: "tuple[str, ...]",
           joined_from: int) -> "Mapping[str, int]":
    """The words of ``units`` and of ``tens``, and every ten from ``joined_from`` on with 1 to 9 after it."""
    compound = {f"{ten}{joint}{unit}": tens[ten] + units[unit]
                for ten in tens if tens[ten] >= joined_from
                for joint in joined_by for unit in units if 1 <= units[unit] <= 9}
    return MappingProxyType({**units, **tens, **compound})


#: A folded word, by language, and the number it says. The numbers that have a gender are here in both
#: («vinte e um», «vinte e uma»), and so are the ones with two spellings: «catorze» and «quatorze»,
#: «dezesseis» and «dezasseis», «twenty-one» and «twenty one».
NUMBER_WORDS: "Mapping[str, Mapping[str, int]]" = MappingProxyType({
    "pt": _table(
        {"zero": 0, "um": 1, "uma": 1, "dois": 2, "duas": 2, "tres": 3, "quatro": 4, "cinco": 5, "seis": 6,
         "sete": 7, "oito": 8, "nove": 9, "dez": 10, "onze": 11, "doze": 12, "treze": 13, "catorze": 14,
         "quatorze": 14, "quinze": 15, "dezesseis": 16, "dezasseis": 16, "dezessete": 17, "dezassete": 17,
         "dezoito": 18, "dezenove": 19, "dezanove": 19},
        {"vinte": 20, "trinta": 30, "quarenta": 40, "cinquenta": 50}, (" e ",), 20),
    "en": _table(
        {"zero": 0, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8,
         "nine": 9, "ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13, "fourteen": 14, "fifteen": 15,
         "sixteen": 16, "seventeen": 17, "eighteen": 18, "nineteen": 19},
        {"twenty": 20, "thirty": 30, "forty": 40, "fifty": 50}, ("-", " "), 20),
    "es": _table(
        {"cero": 0, "uno": 1, "una": 1, "dos": 2, "tres": 3, "cuatro": 4, "cinco": 5, "seis": 6, "siete": 7,
         "ocho": 8, "nueve": 9, "diez": 10, "once": 11, "doce": 12, "trece": 13, "catorce": 14,
         "quince": 15, "dieciseis": 16, "diecisiete": 17, "dieciocho": 18, "diecinueve": 19,
         "veintiuno": 21, "veintiuna": 21, "veintidos": 22, "veintitres": 23, "veinticuatro": 24,
         "veinticinco": 25, "veintiseis": 26, "veintisiete": 27, "veintiocho": 28, "veintinueve": 29},
        {"veinte": 20, "treinta": 30, "cuarenta": 40, "cincuenta": 50}, (" y ",), 30),
})
