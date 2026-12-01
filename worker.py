"""Premier workflow Mistral d'Alexandre : worker et workflow en un seul fichier."""

import asyncio
import signal
from datetime import UTC, datetime

import mistralai.workflows as workflows
from pydantic import BaseModel


class PremierTestInput(BaseModel):
    name: str = "Alexandre"


class PremierTestOutput(BaseModel):
    message: str
    horodatage: str


@workflows.activity()
async def construire_message(name: str) -> tuple[str, str]:
    """Construit le message de test et l'horodatage."""
    message = f"Bonjour {name}, ton premier workflow Mistral tourne correctement."
    return message, datetime.now(UTC).isoformat()


@workflows.workflow.define(
    name="premier-test",
    workflow_display_name="Premier test",
    workflow_description="Premier workflow d'Alexandre : vérifie que la mécanique déploiement + planification fonctionne.",
)
class PremierTestWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: PremierTestInput) -> PremierTestOutput:
        message, horodatage = await construire_message(input.name)
        return PremierTestOutput(message=message, horodatage=horodatage)


async def main() -> None:
    served = asyncio.current_task()

    def _stop(stop_signal: signal.Signals) -> None:
        if served is not None:
            served.cancel()

    loop = asyncio.get_running_loop()
    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(stop_signal, _stop, stop_signal)

    try:
        await workflows.run_worker([PremierTestWorkflow, construire_message])
    except asyncio.CancelledError:
        print("Worker arrêté proprement.", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
