"""Class-based recipes."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from blprint import (
    Action,
    Engine,
    ExecutionMode,
    InMemoryTarget,
    Recipe,
    RecipeError,
    RecipeSpec,
    Ref,
    assert_idempotent,
    server_field,
)
from blprint.authoring import (
    RecipeClass,
    computed,
    input_param,
    nested,
    output,
    patch,
    resource,
    validation,
)


@dataclass
class User:
    id: int
    active: bool


@dataclass
class Project:
    name: str
    owner_id: int
    id: str = server_field()
    number: str = server_field()


@dataclass
class Ticket:
    summary: str
    project_id: str
    id: str = server_field()


class Directory:
    async def get_user(self, email: str) -> User:
        return User(id=len(email), active=not email.startswith("inactive"))


class Members(RecipeClass):
    project_id: str = input_param()
    emails: list[str] = input_param()

    @resource(
        object_type="membership",
        for_each=Ref("inputs.emails"),
        lookup_fields=("project", "user"),
    )
    def memberships(self, email: str) -> dict:
        return {"project": self.project_id, "user": email}

    @output
    def ids(self, memberships) -> list[str]:
        return [member.id for member in memberships.values()]


class Workspace(RecipeClass):
    recipe_name = "workspace"

    name: str = input_param()
    owner_email: str = input_param()
    members: list[str] = input_param(default=[])
    create_ticket: bool = input_param(default=True)

    @computed
    async def owner(self) -> User:
        return await self.context.get_user(self.owner_email)

    @validation
    def validate_owner(self, owner: User) -> None:
        if not owner.active:
            raise ValueError("Owner must be active")

    @resource(lookup_fields=("name",))
    def project(self, owner: User) -> Project:
        return Project(name=self.name, owner_id=owner.id)

    @resource(lookup_fields=("project_id",))
    def ticket(self, project: Project) -> Ticket | None:
        if not self.create_ticket:
            return None
        return Ticket(
            summary=f"Configure {project.number}", project_id=project.id
        )

    @nested(Members)
    def access(self, project: Project) -> dict:
        return {"project_id": project.id, "emails": self.members}

    @patch("project")
    def finalize(self, ticket: Ticket | None) -> dict | None:
        return {"ticket": ticket.id} if ticket else None

    @output
    def project_number(self, project: Project) -> str:
        return project.number

    @output
    def member_ids(self, access) -> list[str]:
        return access.ids


@pytest.fixture
def target() -> InMemoryTarget:
    return InMemoryTarget(
        generate={"project": lambda id, data: {"number": f"N-{id}"}}
    )


INPUTS = {"name": "demo", "owner_email": "o@x", "members": ["a", "b"]}


async def test_class_based_recipe(target) -> None:
    engine = Engine(target, context=Directory())
    plan = await engine.plan(Workspace, INPUTS)
    plan.raise_for_error()
    assert {k: v.action for k, v in plan.objects.items()} == {
        "project": Action.PLANNED_CREATE,
        "ticket": Action.BLOCKED,
        "access.memberships[a]": Action.BLOCKED,
        "access.memberships[b]": Action.BLOCKED,
        "finalize": Action.BLOCKED,
    }
    report = await engine.run(Workspace, INPUTS)
    report.raise_for_error()
    [record] = target.records("project").values()
    assert record == {
        "name": "demo",
        "owner_id": 3,
        "number": "N-project-1",
        "ticket": report.object_ids["ticket"],
    }
    assert report.objects["ticket"].value.summary == "Configure N-project-1"
    assert report.outputs["project_number"] == "N-project-1"
    assert len(report.outputs["member_ids"]) == 2
    await assert_idempotent(engine, Workspace, INPUTS)


async def test_optional_resource(target) -> None:
    report = await Engine(target, context=Directory()).run(
        Workspace, {**INPUTS, "create_ticket": False}
    )
    report.raise_for_error()
    assert report.objects["ticket"].action is Action.SKIPPED
    assert report.objects["finalize"].action is Action.SKIPPED


async def test_validation_and_inputs(target) -> None:
    engine = Engine(target, context=Directory())
    report = await engine.run(Workspace, {**INPUTS, "owner_email": "inactive@x"})
    assert "Owner must be active" in report.errors[0].message
    for bad in ({}, {**INPUTS, "typo": 1}):
        report = await engine.run(Workspace, bad, mode=ExecutionMode.VALIDATE)
        assert report.errors[0].code == "input_invalid"
    assert target.calls == []


def test_steps_can_be_unit_tested_directly() -> None:
    workspace = Workspace(name="n", owner_email="o")
    assert workspace.project(User(7, True)) == Project("n", 7)
    assert workspace.members == []
    assert workspace.members is not Workspace(name="n", owner_email="o").members


async def test_inheritance(target) -> None:
    class Child(Workspace):
        recipe_name = "child"
        prefix: str = input_param(default="x")

        @resource(lookup_fields=("name",))
        def project(self, owner: User) -> Project:
            return Project(name=f"{self.prefix}-{self.name}", owner_id=owner.id)

        ticket = None
        finalize = None

    recipe = Child.compile()
    assert isinstance(recipe, Recipe)
    assert [spec.key for spec in recipe.objects] == ["project", "access"]
    assert isinstance(recipe.objects[1], RecipeSpec)
    report = await Engine(target, context=Directory()).run(Child, INPUTS)
    report.raise_for_error()
    assert [p["name"] for p in target.records("project").values()] == ["x-demo"]


def test_unknown_parameter_is_reported() -> None:
    class Bad(RecipeClass):
        @computed
        def value(self, project) -> int:
            return 1

        @resource
        def project(self) -> dict:
            return {}

    with pytest.raises(RecipeError, match="Bad.value.*'project'"):
        Bad.compile()
