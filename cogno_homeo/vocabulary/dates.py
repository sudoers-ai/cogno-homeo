"""The weekdays and the months, in Portuguese, English and Spanish.

The names as they are WRITTEN are :data:`WEEKDAY_NAMES` and :data:`MONTH_NAMES`, by language and in order.
The tables that READ (:data:`WEEKDAYS`, :data:`MONTHS`, :data:`MONTHS_AFTER_DE`) have folded keys, in the
three languages at once: fold a word (:func:`cogno_homeo.vocabulary.text.fold`) before you look it up.

Words and numbers only. Whether a word of these tables is a date in a given sentence («em maio», «may
I») is a question for whoever reads the sentence.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Mapping

from cogno_homeo.vocabulary.text import fold

__all__ = ["MONTHS", "MONTHS_AFTER_DE", "MONTH_NAMES", "WEEKDAYS", "WEEKDAY_CODES", "WEEKDAY_NAMES"]

#: The weekdays as they are written, by language, in the order of ``date.weekday()``: Monday first.
WEEKDAY_NAMES: "Mapping[str, tuple[str, ...]]" = MappingProxyType({
    "pt": ("segunda-feira", "terça-feira", "quarta-feira", "quinta-feira", "sexta-feira", "sábado",
           "domingo"),
    "en": ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"),
    "es": ("lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"),
})

#: The months as they are written, by language, January first.
MONTH_NAMES: "Mapping[str, tuple[str, ...]]" = MappingProxyType({
    "pt": ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro",
           "outubro", "novembro", "dezembro"),
    "en": ("January", "February", "March", "April", "May", "June", "July", "August", "September",
           "October", "November", "December"),
    "es": ("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre",
           "octubre", "noviembre", "diciembre"),
})

#: The codes a schedule is stored with, in the order of ``date.weekday()``. They are codes and no words of
#: any language, so nobody has to translate them.
WEEKDAY_CODES: "tuple[str, ...]" = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")

#: The name of a weekday, 0 (Monday) to 6. The Portuguese ones stand without «-feira», the way they are
#: said. Full names only: a short one («seg», «mon», «mar») is another word too often.
WEEKDAYS: "Mapping[str, int]" = MappingProxyType({
    fold(name).removesuffix("-feira"): index
    for names in WEEKDAY_NAMES.values() for index, name in enumerate(names)
})

#: The name of a month, 1 to 12: the full names, and the short ones that are no everyday word.
MONTHS: "Mapping[str, int]" = MappingProxyType({
    **{fold(name): number for names in MONTH_NAMES.values() for number, name in enumerate(names, start=1)},
    "setiembre": 9,
    "jan": 1, "ene": 1, "feb": 2, "fev": 2, "mar": 3, "abr": 4, "apr": 4, "mai": 5, "jun": 6, "jul": 7,
    "aug": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12, "dic": 12,
})

#: The short names that ARE everyday words («10 out of 10», «dez pessoas»). In a sentence they name a month
#: only after «de» or «del» («15 de out»); where the whole text is one month («out») they need nothing.
MONTHS_AFTER_DE: "Mapping[str, int]" = MappingProxyType({"ago": 8, "set": 9, "out": 10, "dez": 12})
