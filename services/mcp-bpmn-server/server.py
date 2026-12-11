import debugpy; debugpy.breakpoint()
import os
import subprocess
from pathlib import Path
from lxml import etree
from mcp.server.fastmcp import FastMCP

# Initialisation du serveur FastMCP
mcp = FastMCP(
    name="bpmn-architect-mcp",
    host="0.0.0.0",
    port=8001
)

SCHEMA_PATH = Path(__file__).parent / "schemas" / "BPMN20.xsd"
LAYOUT_SCRIPT = Path(__file__).parent / "layout.js"
BPMN_NS = "http://www.omg.org/spec/BPMN/20100524/MODEL"


def _load_xsd_validator() -> etree.XMLSchema:
    """Charge le schéma XSD BPMN 2.0 local."""
    if not SCHEMA_PATH.exists():
        raise FileNotFoundError(f"Schéma XSD introuvable : {SCHEMA_PATH}")
    parser = etree.XMLParser(load_dtd=False, no_network=True)
    schema_doc = etree.parse(str(SCHEMA_PATH), parser)
    return etree.XMLSchema(schema_doc)


def _check_semantic_rules(root: etree._Element) -> list[str]:
    """Vérifie des règles structurelles BPMN au-delà du simple XSD."""
    errors = []
    ns = {"bpmn": BPMN_NS}

    processes = root.xpath("//bpmn:process", namespaces=ns)
    if not processes:
        errors.append("Aucun élément <bpmn:process> trouvé dans le document.")
        return errors

    for proc in processes:
        proc_id = proc.get("id", "sans_id")
        starts = proc.xpath(".//bpmn:startEvent", namespaces=ns)
        ends = proc.xpath(".//bpmn:endEvent", namespaces=ns)
        if not starts:
            errors.append(f"Le processus '{proc_id}' ne contient aucun <bpmn:startEvent>.")
        if not ends:
            errors.append(f"Le processus '{proc_id}' ne contient aucun <bpmn:endEvent>.")

        # Vérification des références des flux de séquence
        all_ids = set(proc.xpath(".//@id"))
        for flow in proc.xpath(".//bpmn:sequenceFlow", namespaces=ns):
            flow_id = flow.get("id", "inconnu")
            src = flow.get("sourceRef")
            tgt = flow.get("targetRef")
            if src not in all_ids:
                errors.append(f"sequenceFlow '{flow_id}' référence un sourceRef inexistant : '{src}'.")
            if tgt not in all_ids:
                errors.append(f"sequenceFlow '{flow_id}' référence un targetRef inexistant : '{tgt}'.")

    return errors


@mcp.tool()
def validate_bpmn_xml(xml_content: str) -> dict:
    """
    Valide un document XML BPMN 2.0 contre le schéma officiel OMG BPMN20.xsd
    et vérifie la cohérence des flux (startEvent, endEvent, sourceRef/targetRef).
    Retourne {'valid': True} ou {'valid': False, 'errors': [...]}.
    """
    try:
        parser = etree.XMLParser(resolve_entities=False, no_network=True)
        doc = etree.fromstring(xml_content.encode("utf-8"), parser)
    except etree.XMLSyntaxError as e:
        return {"valid": False, "errors": [f"Erreur de syntaxe XML : {str(e)}"]}

    errors = []

    # 1. Validation XSD officielle
    try:
        schema = _load_xsd_validator()
        if not schema.validate(doc):
            for err in schema.error_log:
                errors.append(f"Ligne {err.line} : {err.message}")
    except Exception as e:
        errors.append(f"Erreur interne de chargement XSD : {str(e)}")

    # 2. Validation sémantique des flux
    errors.extend(_check_semantic_rules(doc))

    if errors:
        return {"valid": False, "errors": errors}

    return {"valid": True, "errors": []}


@mcp.tool()
def compute_bpmn_layout(xml_content: str) -> dict:
    """
    Génère automatiquement les coordonnées graphiques (bpmndi:BPMNDiagram)
    d'un fichier XML BPMN 2.0 valide afin qu'il puisse être affiché dans bpmn-js.
    """
    try:
        result = subprocess.run(
            ["node", str(LAYOUT_SCRIPT)],
            input=xml_content,
            text=True,
            capture_output=True,
            timeout=15,
            check=False
        )
        if result.returncode != 0:
            return {
                "success": False,
                "error": result.stderr.strip() or "Échec inconnu de bpmn-auto-layout."
            }
        return {"success": True, "xml_with_layout": result.stdout}
    except subprocess.TimeoutExpired:
        return {"success": False, "error": "Délai dépassé lors du calcul du layout BPMN."}
    except Exception as e:
        return {"success": False, "error": str(e)}


@mcp.tool()
def finalize_bpmn_diagram(xml_content: str) -> dict:
    """
    Pipeline complet en une étape :
    1. Valide le XML BPMN logique généré par l'agent.
    2. Calcule le layout graphique automatique (coordonnées X/Y).
    3. Re-valide le XML final complet contre BPMN20.xsd.
    """
    # Étape 1 : validation initiale
    initial_check = validate_bpmn_xml(xml_content)
    if not initial_check["valid"]:
        return {
            "status": "INVALID_INPUT_XML",
            "errors": initial_check["errors"]
        }

    # Étape 2 : calcul des coordonnées graphiques
    layout_res = compute_bpmn_layout(xml_content)
    if not layout_res["success"]:
        return {
            "status": "LAYOUT_ERROR",
            "errors": [layout_res["error"]]
        }

    final_xml = layout_res["xml_with_layout"]

    # Étape 3 : validation finale du document avec diagramme
    final_check = validate_bpmn_xml(final_xml)
    if not final_check["valid"]:
        return {
            "status": "INVALID_FINAL_XML",
            "errors": final_check["errors"]
        }

    return {
        "status": "SUCCESS",
        "bpmn_xml": final_xml
    }


if __name__ == "__main__":
    # Permet de lancer le serveur en 'stdio' (pour tests CLI directs)
    # ou en 'sse' (pour le conteneur Docker connecté à FastAPI / n8n)
    transport = os.getenv("MCP_TRANSPORT", "sse")
    # import debugpy
    # debugpy.breakpoint()
    mcp.run(transport=transport)