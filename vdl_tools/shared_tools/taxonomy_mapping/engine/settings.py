"""
The settings of one taxonomy mapping
====================================

``MappingSettings`` holds what differs between taxonomies (One Earth, Drawdown, ...). Each project
makes one in its own repo and passes it to the engine's functions; the engine never names a level or
an entry itself. What one run says in its own words (notes, page addresses) is not here: the project passes
it to the reports. The full list is in docs/TAXONOMY_MAPPING_ENGINE_DESIGN.md.
"""

from dataclasses import dataclass, field

# What a parent's question says about its children (VIB-305):
# "left out": the parent's own definition only;
# "examples": the children's names, as examples that show how wide the parent is, not a complete list;
# "complete list": the children's names, as the only work that counts (no wording written yet).
CHILDREN_CHOICES = ("left out", "examples", "complete list")

# The three prompts that ask about a parent
MODELS_ASKED = ("jev", "labeller", "checker")

# The files an export writes; export.py says what each holds
EXPORT_TABLES = ("funding", "paths", "text_paths", "orgs", "dashboard_funding", "dashboard_evidence",
                 "dashboard_orgs", "dashboard_flags", "dashboard_taxonomy")


# Report 4's instructions for naming a group of similar subjects (reports/subject_topics.py). The answers are
# stored under this text, so changing it pays for every name again.
TOPIC_INSTRUCTIONS = """You name groups of similar subjects of organizations' work. All the work in this request
matches the same category of a climate-solutions taxonomy but none of the narrower solutions under it.
For each group, give a short plain name in English (2 to 6 words) that covers its subjects, written as a
topic of work (for example "River and stream cleanups"). Don't judge whether the work belongs in the taxonomy.
Answer for every group id you are given, and only those."""


@dataclass(frozen=True, kw_only=True)
class MappingSettings:
    """What one taxonomy sets. Values are fixed once made; use ``dataclasses.replace`` for a variant."""

    # --- names, as report pages show them ---
    project: str                 # e.g. "One Earth"
    taxonomy_name: str           # e.g. "One Earth Solutions taxonomy"
    taxonomy_owner: str          # who receives suggestions about the taxonomy

    # --- the three levels every text is asked about, top to bottom, and the workbook sheet of each ---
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

    # --- Jev's deep pass (jev_scoring.py): under which parents the deepest level is asked about ---
    # every parent Jev scored this or more, matched or not; None: only the parents the text matched
    deep_pass_from: float | None

    # --- checker (band_checker.py) ---
    checker_version: str                        # a name for these instructions, e.g. "oc1e"
    checker_instructions: str                   # the text sent before every request; the entry names are added to it
    checker_model: str = "anthropic/claude-sonnet-5.5"      # a Claude model, through the Vercel gateway
    checker_effort: str = "low"
    checker_max_output_tokens: int = 4000
    # the heading above the text in a request, for each kind of text
    text_headings: dict[str, str] = field(
        default_factory=lambda: {"line of work": "Line of work", "description": "Organization description"})

    # --- match rule (match_rules.py); every cutoff is on Jev's score ---
    check_band: tuple[float, float]             # the checker reads from the first up to (not including) the second
    main_cutoff: float = 0.7                    # plain cutoff rule: every entry from here up,
    fallback_cutoff: float = 0.5                # or from here up for a text with nothing at the main cutoff,
    child_cutoff: float = 0.6                   # then the children of a matched entry from here up
    deepest_cutoff: float = 0.8                 # a deepest entry under a matched parent

    # --- export (export.py) ---
    # how much each text counts in the funding split: a line of work by its prominence, or a description
    text_counts: dict[str, float] = field(
        default_factory=lambda: {"core": 1, "secondary": 1, "minor": 1, "description": 1})
    # a text that stops above the checked level moves down to its organization's entry from this score up
    stopped_line_cutoff: float | None = 0.2     # None: it stays where it stopped
    other_suffix: str = " (other)"              # the dashboard's name for a path that stops above the checked level
    dashboard_colors: dict[str, str] = field(default_factory=dict)   # top-level entry -> its color in the dashboard
    export_files: dict[str, str]                # one file name per name in EXPORT_TABLES

    # --- Report 4 (reports/improvement_report.py, reports/subject_topics.py) ---
    label_colors: dict[str, str] = field(default_factory=dict)   # top-level entry -> color of its labels in charts
    middle_entries_shown: int = 15              # bars in the "where it stops" chart
    # Stopped work left out of the likely missing entries, because an existing entry covers it already:
    # work that matches a checked-level entry elsewhere in the taxonomy,
    leave_out_placed_elsewhere: bool = True
    # and work for which the checker named a better existing entry
    leave_out_better_existing: bool = True
    # a taxonomy that isn't about climate solutions needs its own wording
    topic_instructions: str = TOPIC_INSTRUCTIONS

    def __post_init__(self):
        if len(self.level_sheets) != 3:
            raise ValueError("level_sheets needs three levels; the match rule and the export are written for three")
        if set(self.export_files) != set(EXPORT_TABLES):
            raise ValueError(f"export_files needs one file name for each of {EXPORT_TABLES}")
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

    @property
    def lowest_cutoff(self) -> float:
        """The lowest Jev score that can change a match. The export needs every score from here up."""
        cutoffs = [self.check_band[0], self.main_cutoff, self.fallback_cutoff, self.child_cutoff]
        if self.stopped_line_cutoff is not None:
            cutoffs.append(self.stopped_line_cutoff)
        return min(cutoffs)


@dataclass(frozen=True, kw_only=True)
class TuningSettings:
    """What one taxonomy sets for tuning: its samples and labellers. An update run doesn't need it."""

    # --- samples (samples.py), in organizations; the last three are per tenth of the funding ranking ---
    sample_seed: int                            # a new number for each new draw
    trial_orgs: int = 5                         # hard cases, to read in full before paying for the rest
    first_per_tenth: int = 10                   # the working sample's first part, labelled and read first
    rest_per_tenth: int = 40                    # the rest of the working sample
    test_per_tenth: int = 40                    # read once, at the end

    # --- the labeller (labeller.py): the reference that everything else is measured against ---
    labeller_version: str                       # a name for these instructions, e.g. "oe1s"
    labeller_instructions: str                  # the project's own answer rules; the taxonomy is added to it
    # a note shown to the labeller under an entry's definition: (level, name) -> text
    labeller_notes: dict[tuple[str, str], str] = field(default_factory=dict)
    labeller_model: str = "anthropic/claude-opus-5.5"       # a Claude model, through the Vercel gateway
    labeller_effort: str = "high"
    labeller_max_output_tokens: int = 32000
    # it is asked about every entry Jev scored this or more, and can add others
    list_floor: float = 0.1

    # --- the labeller of the deepest level (deepest_labeller.py): same model and effort ---
    deepest_labeller_version: str
    deepest_labeller_instructions: str
