"""Provision a workspace across two systems. Run: python examples/workspace.py"""

import asyncio

from blprint import (
    Engine,
    InMemoryTarget,
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeSpec,
    Ref,
)

access = Recipe(
    name="access",
    objects=(
        ObjectSpec(
            key="group",
            object_type="group",
            fields={"project_id": Ref("inputs.project_id")},
            lookup_fields=("project_id",),
        ),
        ObjectGroup(
            key="memberships",
            for_each=Ref("inputs.members"),
            factory=lambda email: ObjectSpec(
                object_type="membership",
                fields={"group_id": Ref("objects.group.id"), "user": email},
                lookup_fields=("group_id", "user"),
            ),
        ),
    ),
    outputs={"group_id": Ref("objects.group.id")},
)

workspace = Recipe(
    name="workspace",
    objects=(
        ObjectSpec(
            key="project",
            object_type="project",
            target="projects",
            fields={"name": Ref("inputs.name")},
            lookup_fields=("name",),
        ),
        RecipeSpec(
            key="access",
            recipe=access,
            inputs={
                "project_id": Ref("objects.project.id"),
                "members": Ref("inputs.members"),
            },
        ),
        ObjectSpec(
            key="ticket",
            object_type="ticket",
            when=lambda ctx: ctx.inputs["create_ticket"],
            fields={"summary": "Configure ${objects.project.number}"},
            lookup_fields=("summary",),
        ),
        # The project was needed to create the ticket; now link it back.
        PatchSpec(
            key="link_ticket",
            target="project",
            fields={"ticket_id": Ref("objects.ticket.id", default=None)},
        ),
    ),
    outputs={
        "project_number": Ref("objects.project.number"),
        "group_id": Ref("objects.access.outputs.group_id"),
    },
)


async def main() -> None:
    projects = InMemoryTarget(
        generate={"project": lambda id, data: {"number": f"PRJ-{id[-1]}"}}
    )
    engine = Engine(InMemoryTarget(), targets={"projects": projects})
    inputs = {"name": "demo", "members": ["ann", "bob"], "create_ticket": True}

    print((await engine.plan(workspace, inputs)).render())

    report = await engine.run(workspace, inputs)
    report.raise_for_error()
    print(report.render())
    print("outputs:", report.outputs, "\n")

    # Nothing changed, so nothing is written.
    print((await engine.run(workspace, inputs)).render())
    print(engine.build_graph(workspace).to_mermaid())


if __name__ == "__main__":
    asyncio.run(main())
