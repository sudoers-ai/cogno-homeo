"""
cogno_homeo.vocabulary — the words that belong to nobody.

The names of the months, the numbers in words, what a person writes before a name, how a language says
thanks: several packages read them, and none of them owns them. They are written here once, in small
modules, by Portuguese, English and Spanish where a language makes a difference:

* :mod:`~cogno_homeo.vocabulary.text` — the accent-and-case fold two texts are compared by;
* :mod:`~cogno_homeo.vocabulary.language` — the family of a language code (``pt`` of ``pt-BR``);
* :mod:`~cogno_homeo.vocabulary.switches` — the words that turn a setting on and off;
* :mod:`~cogno_homeo.vocabulary.figures` — whether a value is a finite number;
* :mod:`~cogno_homeo.vocabulary.failures` — the HTTP status an exception carries;
* :mod:`~cogno_homeo.vocabulary.dates` — the weekdays and the months;
* :mod:`~cogno_homeo.vocabulary.counting` — the numbers in words, 0 to 59;
* :mod:`~cogno_homeo.vocabulary.names` — the particles, the articles and the titles around a name;
* :mod:`~cogno_homeo.vocabulary.courtesy` — greetings, thanks and goodbyes.

**There is no list per subject, on purpose.** Two readers of courtesies seldom want the same ones, and a
list wide enough for both gives each of them words it must not have. What is shared is the GROUP: a small
``frozenset`` with a name and ONE language. A reader takes the groups it wants whole and adds the words
that are only its own::

    from cogno_homeo.vocabulary.courtesy import GREETING_PT, THANKS_PT

    OPENERS = GREETING_PT | THANKS_PT | frozenset({"prezados"})

Every word is already folded (:func:`~cogno_homeo.vocabulary.text.fold`), except the names written to be
SHOWN, in :mod:`~cogno_homeo.vocabulary.dates`: fold a word before you look it up. No table can be changed
by who reads it, and no function raises, whatever it is given.

Pure data and pure functions, over the standard library alone. ``import cogno_homeo`` does not load any
of this; import the module you need.
"""
