"""
The settings of one taxonomy mapping
====================================

``MappingSettings`` holds what differs between taxonomies (One Earth, Drawdown, ...). Each project
makes one in its own repo and passes it to the engine's functions; the engine never names a level or
an entry itself. It holds what the taxonomy and questions need today. The settings of the later steps
(Jev passes, checker, match rule, export, reports) are added here as those steps move in; the full
list is in docs/TAXONOMY_MAPPING_ENGINE_DESIGN.md.
"""

from dataclasses import dataclass, field

# What a parent's question says about its children (VIB-305):
# "left out": the parent's own definition only;
# "examples": the children's names, as examples that show how wide the parent is, not a complete list;
# "complete list": the children's names, as the only work that counts (no wording written yet).
CHILDREN_CHOICES = ("left out", "examples", "complete list")

# The three prompts that ask about a parent
MODELS_ASKED = ("jev", "labeller", "checker")


@dataclass(frozen=True, kw_only=True)
class MappingSettings:
    """What one taxonomy sets. Values are fixed once made; use ``dataclasses.replace`` for a variant."""

    # --- names, as report pages show them ---
    project: str                 # e.g. "One Earth"
    taxonomy_name: str           # e.g. "One Earth Solutions taxonomy"
    taxonomy_owner: str          # who receives suggestions about the taxonomy

    # --- levels every text is asked about, top to bottom, and the workbook sheet of each ---
    level_sheets: dict[str, str]                # e.g. {"Pillar": "Pillars", "Sub-Pillar": "SubPillars", ...}

    # --- the deepest level, asked about only under some parents ---
    deepest_level: str                          # its name in questions and output columns, e.g. "Sub-Term"
    deepest_level_plural: str
    deepest_sheets: list[str]                   # its workbook sheets
    deepest_name_column: str                    # the workbook column with its entries' names
    deepest_definition_column: str              # the workbook column with their definitions
    deepest_id_column: str                      # the name of its id column in the outputs

    # --- taxonomy versions: workbook file name -> (id prefix, id prefix of the deepest level) ---
    # A new workbook gets new prefixes, so scores or labels of two versions can't be joined by accident.
    id_prefixes: dict[str, tuple[str, str]]

    # --- entries the owner does not recommend: mapped like any other, with a flag ---
    not_recommended_column: str | None = None   # workbook column, 1 = not recommended (None: no such flag)
    not_recommended_mark: str | None = None     # older workbooks: a mark at the end of the name, e.g. "*"
    recommended_exceptions: list[str] = field(default_factory=list)   # deepest entries that never get the flag

    # --- questions ---
    # filled with {level}, {name}, {parent}, {definition}
    question: str
    # filled with {level}, {name}, {solution} (the entry's parent), {definition}
    deepest_question: str
    question_version: str                       # a name for this wording, kept with the scores
    # changes to single entries: (level, name) -> {"condition": text added to the question,
    # "criteria": {"true": ..., "false": ...}}, either or both
    entry_changes: dict[tuple[str, str], dict] = field(default_factory=dict)
    # which top-level entries' questions share a request; None: every question in one request.
    # The first group also carries every question above the checked level.
    request_groups: dict[str, list[str]] | None = None

    # --- what a checked-level question says about its children, for each prompt ---
    children_in_question: dict[str, str]        # e.g. {"jev": "left out", "labeller": ..., "checker": ...}
    children_may_differ: bool = False           # True only when the prompts differ on purpose

    def __post_init__(self):
        if set(self.children_in_question) != set(MODELS_ASKED):
            raise ValueError(f"children_in_question needs one choice for each of {MODELS_ASKED}")
        choices = set(self.children_in_question.values())
        if not choices <= set(CHILDREN_CHOICES):
            raise ValueError(f"children_in_question can be {CHILDREN_CHOICES}, not {choices}")
        # different choices make Jev, the labeller and the checker answer different questions
        if len(choices) > 1 and not self.children_may_differ:
            raise ValueError(f"children_in_question differs between prompts: {self.children_in_question}. "
                             "Make them the same, or set children_may_differ=True if it is intended.")

    @property
    def levels(self) -> list[str]:
        """The levels every text is asked about, top to bottom."""
        return list(self.level_sheets)

    @property
    def top_level(self) -> str:
        """The first level."""
        return self.levels[0]

    @property
    def checked_level(self) -> str:
        """The last of ``levels``: the one the checker reads, and the parent of the deepest level."""
        return self.levels[-1]
