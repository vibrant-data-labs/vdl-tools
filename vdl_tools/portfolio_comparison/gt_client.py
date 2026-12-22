"""GT datamart client construction — one place, three credential sources.

Order: ``GT_DATAMART_PG_*`` env vars (the client's native mechanism), then a
``[gt_datamart]`` section in the VDL config.ini (host/port/user/password/
database), then the datamart server every other vdl-tools reader uses
(``get_datamart_postgres_config``: ``[postgres_datamart]`` laid over
``[postgres]``). Every portfolio_comparison lane that talks to the datamart
builds its client here, so engagement commands run bare — no env injection
ritual.

The first two are explicit and still win, so a machine that set either one
keeps the server it names: when the datamart moves, edit or remove them. A
machine that set neither follows ``[postgres_datamart]`` with the rest.
"""


def make_gt_client():
    from givingtuesday_datamart.client.client import GtDatamartClient

    try:
        return GtDatamartClient()
    except RuntimeError:
        pass  # env vars not set — fall through to config.ini

    from vdl_tools.shared_tools.tools.config_utils import (
        get_configuration,
        get_datamart_postgres_config,
    )

    cfg = get_configuration()
    if "gt_datamart" not in cfg:
        return GtDatamartClient(**get_datamart_postgres_config(cfg), database="gt_datamart")
    section = cfg["gt_datamart"]
    return GtDatamartClient(
        host=section.get("host"),
        port=int(section.get("port", 5432)),
        user=section.get("user"),
        password=section.get("password"),
        database=section.get("database", "gt_datamart"),
    )
