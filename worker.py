"""Workflows Mistral d'Alexandre : premier-test et veille hebdo AFP inondations."""

import asyncio
import signal
from datetime import UTC, datetime, timedelta

import mistralai.workflows as workflows
from mistralai.workflows.client import get_mistral_client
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


@workflows.workflow.define(name="premier-test")
class PremierTestWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: PremierTestInput) -> PremierTestOutput:
        message, horodatage = await construire_message(input.name)
        return PremierTestOutput(message=message, horodatage=horodatage)


class VeilleInput(BaseModel):
    sujet: str = "inondations, crues et gestion de l'eau en Seine-Maritime (France)"
    jours: int = 7


class VeilleOutput(BaseModel):
    sujet: str
    periode: str
    resume: str
    horodatage: str


@workflows.activity()
async def collecter_veille_agences(sujet: str, aujourdhui: str, periode: str) -> str:
    """Recherche d'actualités premium (dépêches d'agences, AFP en priorité) via l'API Conversations."""
    client = get_mistral_client()
    reponse = await client.beta.conversations.start_async(
        model="mistral-medium-latest",
        inputs=[
            {
                "role": "user",
                "content": (
                    f"Aujourd'hui, nous sommes le {aujourdhui}. Rédige une veille d'actualité sur : "
                    f"{sujet}, pour la période {periode} exclusivement. "
                    "Recherche les dépêches d'agences (AFP en priorité) et les articles de presse "
                    "de référence publiés entre ces deux dates. "
                    f"Le titre de la veille doit contenir la période exacte « {periode} » : "
                    "n'utilise aucune autre période, ne recalcule pas les dates. "
                    "Ensuite : 5 à 10 points factuels du plus important au moins important, "
                    "chacun daté et avec le nom de sa source, puis une ligne « À surveiller » "
                    "avec les prochains rendez-vous attendus. "
                    "Si l'actualité de la période est pauvre, dis-le clairement au lieu de "
                    "remplir avec du hors-sujet ou avec des événements antérieurs à la période."
                ),
            }
        ],
        tools=[{"type": "web_search_premium"}],
    )
    textes = []
    for element in reponse.outputs:
        contenu = getattr(element, "content", None)
        if contenu and getattr(element, "type", "") == "message.output":
            for morceau in contenu:
                texte = getattr(morceau, "text", None)
                if texte:
                    textes.append(texte)
    return "\n\n".join(textes) or "La veille n'a produit aucun texte cette semaine."


@workflows.activity()
async def horodater() -> tuple[str, str, str]:
    fin = datetime.now(UTC)
    debut = fin - timedelta(days=7)
    return (
        fin.isoformat(),
        fin.strftime("%d/%m/%Y"),
        f"du {debut.strftime('%d/%m/%Y')} au {fin.strftime('%d/%m/%Y')}",
    )


@workflows.workflow.define(name="veille-inondations")
class VeilleInondationsWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: VeilleInput) -> VeilleOutput:
        horodatage, aujourdhui, periode = await horodater()
        resume = await collecter_veille_agences(input.sujet, aujourdhui, periode)
        return VeilleOutput(
            sujet=input.sujet,
            periode=periode,
            resume=resume,
            horodatage=horodatage,
        )


async def main() -> None:
    served = asyncio.current_task()

    def _stop(stop_signal: signal.Signals) -> None:
        if served is not None:
            served.cancel()

    loop = asyncio.get_running_loop()
    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(stop_signal, _stop, stop_signal)

    try:
        await workflows.run_worker([PremierTestWorkflow, VeilleInondationsWorkflow])
    except asyncio.CancelledError:
        print("Worker arrêté proprement.", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
