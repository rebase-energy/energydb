"""The Energy Data Model as the catalogue a model file extends standard types from."""

from __future__ import annotations

from typing import Any

import energydatamodel as edm
import pytest
from energydb import catalogue
from entitydb.datamodel import DataModelError, load_model_source

MODEL_FILE = (
    "import energydatamodel as edm\n"
    "from energydatamodel.battery import Battery as StandardBattery\n"
    "from entitydb.datamodel import field, parts, record_type\n\n"
    f'STANDARD = {{"energydatamodel": "{".".join(edm.__version__.split(".")[:2])}"}}\n\n\n'
    "@record_type\n"
    "class WindTurbine(edm.wind.WindTurbine):\n"
    "    owner_code: str | None = field()\n\n\n"
    "@record_type\n"
    "class Battery(StandardBattery):\n"
    '    warranty_years: float | None = field(unit="year")\n\n\n'
    "@record_type\n"
    "class Depot:\n"
    "    turbines: list[WindTurbine] = parts()\n"
)


def by_slug(described: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {a["slug"]: a for a in described["attributes"]}


def test_a_class_is_described_with_its_names_units_and_quantities():
    turbine = catalogue.describe(edm.wind.WindTurbine)
    assert (turbine["name"], turbine["singular"], turbine["plural"]) == (
        "wind-turbines",
        "Wind turbine",
        "Wind turbines",
    )
    fields = by_slug(turbine)
    assert (fields["capacity"]["type"], fields["capacity"]["unit"], fields["capacity"]["quantity"]) == (
        "number",
        "MW",
        "power_capacity",
    )
    assert (fields["hub_height"]["title"], fields["hub_height"]["unit"]) == ("Hub height", "m")
    assert "quantity" not in fields["hub_height"]
    assert fields["commissioning_date"]["type"] == "date" and fields["geometry"]["type"] == "geometry"
    # A table is the class's own, and the framework's fields are not the type's.
    assert not {"power_curve", "id", "name", "members", "timeseries", "extra"} & set(fields)


def test_names_follow_the_class_names():
    described = catalogue.standard_types()
    assert (described["Battery"]["name"], described["Battery"]["plural"]) == ("batteries", "Batteries")
    assert (described["PVSystem"]["name"], described["PVSystem"]["singular"]) == ("pv-systems", "PV system")
    assert described["Site"]["description"] == "A geographic site containing one or more assets."
    assert "`" not in (described["PVSystem"]["description"] or "")


def test_the_catalogue_holds_types_a_workspace_can_have_records_of():
    described = catalogue.standard_types()
    assert {"WindTurbine", "WindFarm", "PVSystem", "Battery", "Site", "HeatPump", "Transformer"} <= set(described)
    # Scaffolding of the hierarchy, and types that sit between two records, are not in it.
    assert not {"Element", "Node", "Asset", "NodeAsset", "Edge", "Line", "Interconnection"} & set(described)
    assert catalogue.standard_type("energydatamodel", "Line") is None
    assert catalogue.standard_type("somewhere.else", "WindTurbine") is None
    assert catalogue.standard_type("energydatamodel.wind", "WindTurbine") == described["WindTurbine"]


def test_a_model_file_extends_standard_types_without_being_run():
    turbine, battery, depot = load_model_source(
        MODEL_FILE, standard=catalogue.standard_type, versions=catalogue.VERSIONS
    )
    assert turbine["name"] == "wind-turbines"
    assert [a["slug"] for a in turbine["attributes"]][-3:] == ["rotor_diameter", "turbine_model", "owner_code"]
    assert by_slug(turbine)["capacity"]["unit"] == "MW"
    assert battery["name"] == "batteries" and by_slug(battery)["warranty_years"]["unit"] == "year"
    assert by_slug(depot)["turbines"]["targets"] == ["wind-turbines"]
    changed = MODEL_FILE.replace(
        "    owner_code: str | None = field()", '    capacity: float | None = field(unit="kW")'
    )
    with pytest.raises(DataModelError, match="it does not change the standard ones"):
        load_model_source(changed, standard=catalogue.standard_type, versions=catalogue.VERSIONS)


@pytest.fixture
def registry():
    """A class of the model takes its name in the model's JSON registry when it is
    defined, a customer's WindTurbine included. Put back what this test replaced."""
    from energydatamodel import json_io

    before = dict(json_io._REGISTRY)
    yield json_io._REGISTRY
    json_io._REGISTRY.clear()
    json_io._REGISTRY.update(before)


def test_the_same_file_run_gives_classes_the_model_accepts(registry):
    """What a program gets when it imports the file: the standard class, with more on it."""
    namespace: dict[str, Any] = {}
    exec(compile(MODEL_FILE, "datamodel.py", "exec"), namespace)  # noqa: S102 - our own text
    # From here on the model's JSON gives the program its own class back under that name.
    assert registry["WindTurbine"] is namespace["WindTurbine"]
    turbine = namespace["WindTurbine"](name="T12", capacity=4.2, hub_height=110.0, owner_code="A-7", lat=57.0, lon=12.0)
    assert isinstance(turbine, edm.wind.WindTurbine)
    assert (turbine.name, turbine.capacity, turbine.owner_code, turbine.latitude) == ("T12", 4.2, "A-7", 57.0)
    assert turbine.id is not None  # the standard class's own identity, not a second one
    assert edm.units.measures(turbine)["capacity"].unit == "MW"


def test_a_file_written_against_another_release_is_refused():
    older = MODEL_FILE.replace(f'"{".".join(edm.__version__.split(".")[:2])}"', '"0.1"')
    with pytest.raises(DataModelError, match="written against energydatamodel 0.1"):
        load_model_source(older, standard=catalogue.standard_type, versions=catalogue.VERSIONS)
