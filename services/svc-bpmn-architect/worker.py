import asyncio
import json
import os
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
#from common.db import processes_col
from db import processes_col

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

SYSTEM_PROMPT = """Tu es un Architecte Solution et Business Analyst expert en modélisation BPMN 2.0.
Ta mission est de transformer la description d'un besoin métier en un diagramme BPMN 2.0 XML complet, clair et strictement valide.

RÈGLES OBLIGATOIRES :
1. Utilise les espaces de noms officiels OMG :
   xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
   xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
   targetNamespace="http://bpmn.io/schema/bpmn"
2. Inclus toujours au moins un <bpmn:startEvent>, des <bpmn:task> (ou userTask/serviceTask), des passerelles (<bpmn:exclusiveGateway>, <bpmn:parallelGateway>) avec des libellés explicites sur les flux sortants, et au moins un <bpmn:endEvent>.
3. NE GÉNÈRE PAS de balises <bpmndi:BPMNDiagram> manuellement : appelle systématiquement l'outil MCP `finalize_bpmn_diagram` avec ton XML logique pour valider le schéma XSD et calculer automatiquement toutes les coordonnées graphiques.
4. Si `finalize_bpmn_diagram` retourne des erreurs XSD ou sémantiques, corrige immédiatement le XML et rappelle `finalize_bpmn_diagram` jusqu'à obtenir `status: "SUCCESS"`.
5. Une fois `status: "SUCCESS"` obtenu, retourne uniquement le XML final validé sans texte superflu autour."""

BPMN2_HARCODED = """
<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" id="Definitions_CreditProcess" targetNamespace="http://bpmn.io/schema/bpmn" exporter="Camunda Modeler" exporterVersion="4.6.0">
  <bpmn:collaboration id="Collaboration_Credit">
    <bpmn:participant id="Participant_Bank" name="Processus d&#39;octroi de crédit" processRef="Process_Credit" />
  </bpmn:collaboration>
  <bpmn:process id="Process_Credit" isExecutable="true">
    <bpmn:laneSet id="LaneSet_Bank">
      <bpmn:lane id="Lane_Client" name="Client">
        <bpmn:flowNodeRef>StartEvent_Demande</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_SignerContrat</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>EndEvent_Accorde</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>EndEvent_Refuse</bpmn:flowNodeRef>
      </bpmn:lane>
      <bpmn:lane id="Lane_CoreBanking" name="Système Core Banking">
        <bpmn:flowNodeRef>Task_CalculerScoring</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Gateway_ControleFichiers</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Gateway_ParallelKYC</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_VerifierIdentiteKYC</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_ControlerLCBFT</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Gateway_JoinKYC</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Gateway_MontantScore</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_NotifierRefus</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_GenererOffre</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>TimerEvent_Retractation</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_DebloquerFonds</bpmn:flowNodeRef>
      </bpmn:lane>
      <bpmn:lane id="Lane_Conseiller" name="Conseiller Clientèle">
        <bpmn:flowNodeRef>Task_InstruireDossier</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Gateway_AvisConseiller</bpmn:flowNodeRef>
      </bpmn:lane>
      <bpmn:lane id="Lane_Directeur" name="Directeur d&#39;Agence">
        <bpmn:flowNodeRef>Task_ValiderDirecteur</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Gateway_AvisDirecteur</bpmn:flowNodeRef>
      </bpmn:lane>
    </bpmn:laneSet>
    <bpmn:startEvent id="StartEvent_Demande" name="Demande de crédit soumise">
      <bpmn:outgoing>Flow_1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:task id="Task_CalculerScoring" name="Calculer le scoring et interroger FICP">
      <bpmn:incoming>Flow_1</bpmn:incoming>
      <bpmn:outgoing>Flow_2</bpmn:outgoing>
    </bpmn:task>
    <bpmn:exclusiveGateway id="Gateway_ControleFichiers" name="Score &#60; 50 ou FICP actif ?">
      <bpmn:incoming>Flow_2</bpmn:incoming>
      <bpmn:outgoing>Flow_RejetImmediat</bpmn:outgoing>
      <bpmn:outgoing>Flow_Poursuivre</bpmn:outgoing>
    </bpmn:exclusiveGateway>
    <bpmn:exclusiveGateway id="Gateway_MontantScore" name="Analyser montant et score">
      <bpmn:incoming>Flow_Poursuivre</bpmn:incoming>
      <bpmn:outgoing>Flow_AutoAccord</bpmn:outgoing>
      <bpmn:outgoing>Flow_ConseillerRequis</bpmn:outgoing>
      <bpmn:outgoing>Flow_DirecteurRequis</bpmn:outgoing>
    </bpmn:exclusiveGateway>
    <bpmn:task id="Task_NotifierRefus" name="Notifier le refus motivé">
      <bpmn:incoming>Flow_RejetImmediat</bpmn:incoming>
      <bpmn:outgoing>Flow_VersRefusEnd</bpmn:outgoing>
    </bpmn:task>
    <bpmn:parallelGateway id="Gateway_ParallelKYC" name="Lancer contrôles conformité">
      <bpmn:incoming>Flow_AutoAccord</bpmn:incoming>
      <bpmn:incoming>Flow_AvisFavorableDirecteur</bpmn:incoming>
      <bpmn:incoming>Flow_AvisFavorableConseiller</bpmn:incoming>
      <bpmn:outgoing>Flow_ToKYC</bpmn:outgoing>
      <bpmn:outgoing>Flow_ToLCB</bpmn:outgoing>
    </bpmn:parallelGateway>
    <bpmn:task id="Task_VerifierIdentiteKYC" name="Vérifier l&#39;identité KYC">
      <bpmn:incoming>Flow_ToKYC</bpmn:incoming>
      <bpmn:outgoing>Flow_FromKYC</bpmn:outgoing>
    </bpmn:task>
    <bpmn:task id="Task_ControlerLCBFT" name="Exécuter le contrôle anti-blanchiment LCB-FT">
      <bpmn:incoming>Flow_ToLCB</bpmn:incoming>
      <bpmn:outgoing>Flow_FromLCB</bpmn:outgoing>
    </bpmn:task>
    <bpmn:parallelGateway id="Gateway_JoinKYC" name="Conformité validée">
      <bpmn:incoming>Flow_FromKYC</bpmn:incoming>
      <bpmn:incoming>Flow_FromLCB</bpmn:incoming>
      <bpmn:outgoing>Flow_VersEditionOffre</bpmn:outgoing>
    </bpmn:parallelGateway>
    <bpmn:task id="Task_GenererOffre" name="Générer l&#39;offre préalable de crédit">
      <bpmn:incoming>Flow_VersEditionOffre</bpmn:incoming>
      <bpmn:outgoing>Flow_VersTimer</bpmn:outgoing>
    </bpmn:task>
    <bpmn:intermediateCatchEvent id="TimerEvent_Retractation" name="Attendre 14 jours de rétractation">
      <bpmn:incoming>Flow_VersTimer</bpmn:incoming>
      <bpmn:outgoing>Flow_VersSignature</bpmn:outgoing>
      <bpmn:timerEventDefinition id="TimerEventDefinition_14Days">
        <bpmn:timeDuration xsi:type="bpmn:tFormalExpression">P14D</bpmn:timeDuration>
      </bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:task id="Task_SignerContrat" name="Signer électroniquement le contrat">
      <bpmn:incoming>Flow_VersSignature</bpmn:incoming>
      <bpmn:outgoing>Flow_VersDeblocage</bpmn:outgoing>
    </bpmn:task>
    <bpmn:task id="Task_DebloquerFonds" name="Débloquer les fonds">
      <bpmn:incoming>Flow_VersDeblocage</bpmn:incoming>
      <bpmn:outgoing>Flow_VersAccordEnd</bpmn:outgoing>
    </bpmn:task>
    <bpmn:endEvent id="EndEvent_Refuse" name="Crédit refusé">
      <bpmn:incoming>Flow_VersRefusEnd</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:endEvent id="EndEvent_Accorde" name="Crédit accordé et débloqué">
      <bpmn:incoming>Flow_VersAccordEnd</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:task id="Task_InstruireDossier" name="Instruire le dossier standard">
      <bpmn:incoming>Flow_ConseillerRequis</bpmn:incoming>
      <bpmn:incoming>Flow_DirecteurRequis</bpmn:incoming>
      <bpmn:outgoing>Flow_VersAvisConseiller</bpmn:outgoing>
    </bpmn:task>
    <bpmn:exclusiveGateway id="Gateway_AvisConseiller" name="Avis du conseiller favorable ?">
      <bpmn:incoming>Flow_VersAvisConseiller</bpmn:incoming>
      <bpmn:outgoing>Flow_AvisDefavorableConseiller</bpmn:outgoing>
      <bpmn:outgoing>Flow_AvisFavorableConseiller</bpmn:outgoing>
      <bpmn:outgoing>Flow_TransmettreDirecteur</bpmn:outgoing>
    </bpmn:exclusiveGateway>
    <bpmn:task id="Task_ValiderDirecteur" name="Valider le dossier par le Directeur">
      <bpmn:incoming>Flow_TransmettreDirecteur</bpmn:incoming>
      <bpmn:outgoing>Flow_VersAvisDirecteur</bpmn:outgoing>
    </bpmn:task>
    <bpmn:exclusiveGateway id="Gateway_AvisDirecteur" name="Avis du directeur favorable ?">
      <bpmn:incoming>Flow_VersAvisDirecteur</bpmn:incoming>
      <bpmn:outgoing>Flow_AvisDefavorableDirecteur</bpmn:outgoing>
      <bpmn:outgoing>Flow_AvisFavorableDirecteur</bpmn:outgoing>
    </bpmn:exclusiveGateway>
    <bpmn:sequenceFlow id="Flow_1" sourceRef="StartEvent_Demande" targetRef="Task_CalculerScoring" />
    <bpmn:sequenceFlow id="Flow_2" sourceRef="Task_CalculerScoring" targetRef="Gateway_ControleFichiers" />
    <bpmn:sequenceFlow id="Flow_RejetImmediat" name="Score &#60; 50 ou FICP actif" sourceRef="Gateway_ControleFichiers" targetRef="Task_NotifierRefus">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">score &lt; 50 || isFicpActive == true</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_Poursuivre" name="Score &#62;= 50 et pas de FICP" sourceRef="Gateway_ControleFichiers" targetRef="Gateway_MontantScore">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">score &gt;= 50 &amp;&amp; isFicpActive == false</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_AutoAccord" name="Montant &#60;= 15000 € et Score &#62;= 75" sourceRef="Gateway_MontantScore" targetRef="Gateway_ParallelKYC">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">amount &lt;= 15000 &amp;&amp; score &gt;= 75</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_ConseillerRequis" name="Montant 15001-50000 € ou Score 50-74" sourceRef="Gateway_MontantScore" targetRef="Task_InstruireDossier">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">(amount &gt; 15000 &amp;&amp; amount &lt;= 50000) || (score &gt;= 50 &amp;&amp; score &lt; 75)</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_DirecteurRequis" name="Montant &#62; 50000 €" sourceRef="Gateway_MontantScore" targetRef="Task_InstruireDossier">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">amount &gt; 50000</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_VersRefusEnd" sourceRef="Task_NotifierRefus" targetRef="EndEvent_Refuse" />
    <bpmn:sequenceFlow id="Flow_ToKYC" sourceRef="Gateway_ParallelKYC" targetRef="Task_VerifierIdentiteKYC" />
    <bpmn:sequenceFlow id="Flow_ToLCB" sourceRef="Gateway_ParallelKYC" targetRef="Task_ControlerLCBFT" />
    <bpmn:sequenceFlow id="Flow_FromKYC" sourceRef="Task_VerifierIdentiteKYC" targetRef="Gateway_JoinKYC" />
    <bpmn:sequenceFlow id="Flow_FromLCB" sourceRef="Task_ControlerLCBFT" targetRef="Gateway_JoinKYC" />
    <bpmn:sequenceFlow id="Flow_VersEditionOffre" sourceRef="Gateway_JoinKYC" targetRef="Task_GenererOffre" />
    <bpmn:sequenceFlow id="Flow_VersTimer" sourceRef="Task_GenererOffre" targetRef="TimerEvent_Retractation" />
    <bpmn:sequenceFlow id="Flow_VersSignature" sourceRef="TimerEvent_Retractation" targetRef="Task_SignerContrat" />
    <bpmn:sequenceFlow id="Flow_VersDeblocage" sourceRef="Task_SignerContrat" targetRef="Task_DebloquerFonds" />
    <bpmn:sequenceFlow id="Flow_VersAccordEnd" sourceRef="Task_DebloquerFonds" targetRef="EndEvent_Accorde" />
    <bpmn:sequenceFlow id="Flow_VersAvisConseiller" sourceRef="Task_InstruireDossier" targetRef="Gateway_AvisConseiller" />
    <bpmn:sequenceFlow id="Flow_AvisDefavorableConseiller" name="Avis défavorable" sourceRef="Gateway_AvisConseiller" targetRef="Task_NotifierRefus">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">advisorApproved == false</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_AvisFavorableConseiller" name="Avis favorable (montant &#60;= 50k)" sourceRef="Gateway_AvisConseiller" targetRef="Gateway_ParallelKYC">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">advisorApproved == true &amp;&amp; amount &lt;= 50000</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_TransmettreDirecteur" name="Avis favorable (montant &#62; 50k)" sourceRef="Gateway_AvisConseiller" targetRef="Task_ValiderDirecteur">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">advisorApproved == true &amp;&amp; amount &gt; 50000</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_VersAvisDirecteur" sourceRef="Task_ValiderDirecteur" targetRef="Gateway_AvisDirecteur" />
    <bpmn:sequenceFlow id="Flow_AvisDefavorableDirecteur" name="Avis directeur défavorable" sourceRef="Gateway_AvisDirecteur" targetRef="Task_NotifierRefus">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">directorApproved == false</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="Flow_AvisFavorableDirecteur" name="Avis directeur favorable" sourceRef="Gateway_AvisDirecteur" targetRef="Gateway_ParallelKYC">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">directorApproved == true</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="BPMNDiagram_Process_Credit">
    <bpmndi:BPMNPlane id="BPMNPlane_Process_Credit" bpmnElement="Process_Credit">
      <bpmndi:BPMNShape id="StartEvent_Demande_di" bpmnElement="StartEvent_Demande">
        <dc:Bounds x="57" y="52" width="36" height="36" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_CalculerScoring_di" bpmnElement="Task_CalculerScoring">
        <dc:Bounds x="175" y="30" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Gateway_ControleFichiers_di" bpmnElement="Gateway_ControleFichiers" isMarkerVisible="true">
        <dc:Bounds x="350" y="45" width="50" height="50" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_NotifierRefus_di" bpmnElement="Task_NotifierRefus">
        <dc:Bounds x="475" y="30" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="EndEvent_Refuse_di" bpmnElement="EndEvent_Refuse">
        <dc:Bounds x="657" y="52" width="36" height="36" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Gateway_MontantScore_di" bpmnElement="Gateway_MontantScore" isMarkerVisible="true">
        <dc:Bounds x="800" y="45" width="50" height="50" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Gateway_ParallelKYC_di" bpmnElement="Gateway_ParallelKYC">
        <dc:Bounds x="950" y="45" width="50" height="50" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_VerifierIdentiteKYC_di" bpmnElement="Task_VerifierIdentiteKYC">
        <dc:Bounds x="1075" y="30" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Gateway_JoinKYC_di" bpmnElement="Gateway_JoinKYC">
        <dc:Bounds x="1250" y="45" width="50" height="50" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_GenererOffre_di" bpmnElement="Task_GenererOffre">
        <dc:Bounds x="1375" y="30" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="TimerEvent_Retractation_di" bpmnElement="TimerEvent_Retractation">
        <dc:Bounds x="1557" y="52" width="36" height="36" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_SignerContrat_di" bpmnElement="Task_SignerContrat">
        <dc:Bounds x="1675" y="30" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_DebloquerFonds_di" bpmnElement="Task_DebloquerFonds">
        <dc:Bounds x="1825" y="30" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="EndEvent_Accorde_di" bpmnElement="EndEvent_Accorde">
        <dc:Bounds x="2007" y="52" width="36" height="36" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_InstruireDossier_di" bpmnElement="Task_InstruireDossier">
        <dc:Bounds x="925" y="170" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Gateway_AvisConseiller_di" bpmnElement="Gateway_AvisConseiller" isMarkerVisible="true">
        <dc:Bounds x="1100" y="185" width="50" height="50" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_ValiderDirecteur_di" bpmnElement="Task_ValiderDirecteur">
        <dc:Bounds x="1225" y="170" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Gateway_AvisDirecteur_di" bpmnElement="Gateway_AvisDirecteur" isMarkerVisible="true">
        <dc:Bounds x="1400" y="185" width="50" height="50" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Task_ControlerLCBFT_di" bpmnElement="Task_ControlerLCBFT">
        <dc:Bounds x="1525" y="170" width="100" height="80" />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="Flow_1_di" bpmnElement="Flow_1">
        <di:waypoint x="93" y="70" />
        <di:waypoint x="175" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_2_di" bpmnElement="Flow_2">
        <di:waypoint x="275" y="70" />
        <di:waypoint x="350" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_RejetImmediat_di" bpmnElement="Flow_RejetImmediat">
        <di:waypoint x="400" y="70" />
        <di:waypoint x="475" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_Poursuivre_di" bpmnElement="Flow_Poursuivre">
        <di:waypoint x="375" y="95" />
        <di:waypoint x="375" y="140" />
        <di:waypoint x="825" y="140" />
        <di:waypoint x="825" y="95" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersRefusEnd_di" bpmnElement="Flow_VersRefusEnd">
        <di:waypoint x="575" y="70" />
        <di:waypoint x="657" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_AutoAccord_di" bpmnElement="Flow_AutoAccord">
        <di:waypoint x="850" y="70" />
        <di:waypoint x="950" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_ConseillerRequis_di" bpmnElement="Flow_ConseillerRequis">
        <di:waypoint x="825" y="95" />
        <di:waypoint x="825" y="210" />
        <di:waypoint x="925" y="210" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_DirecteurRequis_di" bpmnElement="Flow_DirecteurRequis">
        <di:waypoint x="825" y="95" />
        <di:waypoint x="825" y="210" />
        <di:waypoint x="925" y="210" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_ToKYC_di" bpmnElement="Flow_ToKYC">
        <di:waypoint x="1000" y="70" />
        <di:waypoint x="1075" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_ToLCB_di" bpmnElement="Flow_ToLCB">
        <di:waypoint x="1000" y="70" />
        <di:waypoint x="1050" y="70" />
        <di:waypoint x="1050" y="140" />
        <di:waypoint x="1500" y="140" />
        <di:waypoint x="1500" y="210" />
        <di:waypoint x="1525" y="210" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_FromKYC_di" bpmnElement="Flow_FromKYC">
        <di:waypoint x="1175" y="70" />
        <di:waypoint x="1250" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersEditionOffre_di" bpmnElement="Flow_VersEditionOffre">
        <di:waypoint x="1300" y="70" />
        <di:waypoint x="1375" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersTimer_di" bpmnElement="Flow_VersTimer">
        <di:waypoint x="1475" y="70" />
        <di:waypoint x="1557" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersSignature_di" bpmnElement="Flow_VersSignature">
        <di:waypoint x="1593" y="70" />
        <di:waypoint x="1675" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersDeblocage_di" bpmnElement="Flow_VersDeblocage">
        <di:waypoint x="1775" y="70" />
        <di:waypoint x="1825" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersAccordEnd_di" bpmnElement="Flow_VersAccordEnd">
        <di:waypoint x="1925" y="70" />
        <di:waypoint x="2007" y="70" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersAvisConseiller_di" bpmnElement="Flow_VersAvisConseiller">
        <di:waypoint x="1025" y="210" />
        <di:waypoint x="1100" y="210" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_AvisDefavorableConseiller_di" bpmnElement="Flow_AvisDefavorableConseiller">
        <di:waypoint x="1125" y="235" />
        <di:waypoint x="1125" y="280" />
        <di:waypoint x="525" y="280" />
        <di:waypoint x="525" y="110" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_AvisFavorableConseiller_di" bpmnElement="Flow_AvisFavorableConseiller">
        <di:waypoint x="1125" y="235" />
        <di:waypoint x="1125" y="280" />
        <di:waypoint x="975" y="280" />
        <di:waypoint x="975" y="95" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_TransmettreDirecteur_di" bpmnElement="Flow_TransmettreDirecteur">
        <di:waypoint x="1150" y="210" />
        <di:waypoint x="1225" y="210" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_VersAvisDirecteur_di" bpmnElement="Flow_VersAvisDirecteur">
        <di:waypoint x="1325" y="210" />
        <di:waypoint x="1400" y="210" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_AvisDefavorableDirecteur_di" bpmnElement="Flow_AvisDefavorableDirecteur">
        <di:waypoint x="1425" y="235" />
        <di:waypoint x="1425" y="280" />
        <di:waypoint x="525" y="280" />
        <di:waypoint x="525" y="110" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_AvisFavorableDirecteur_di" bpmnElement="Flow_AvisFavorableDirecteur">
        <di:waypoint x="1425" y="235" />
        <di:waypoint x="1425" y="280" />
        <di:waypoint x="975" y="280" />
        <di:waypoint x="975" y="95" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_FromLCB_di" bpmnElement="Flow_FromLCB">
        <di:waypoint x="1575" y="250" />
        <di:waypoint x="1575" y="280" />
        <di:waypoint x="1275" y="280" />
        <di:waypoint x="1275" y="95" />
      </bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>
"""
async def generate_bpmn_from_llm(prompt: str) -> str:
    """Appelle LLM de manière asynchrone pour générer et valider un XML BPMN 2.0."""
    if not prompt or not prompt.strip():
        raise ValueError("Le prompt métier ne peut pas être vide.")
    
    return BPMN2_HARCODED.removeprefix('"""').removesuffix('"""').strip()

async def consume():
    consumer = AIOKafkaConsumer(
        "bpmn.prompts.requested",
        bootstrap_servers=KAFKA_SERVERS,
        group_id="group-bpmn-architect",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    await consumer.start()
    await producer.start()
    print("[svc-bpmn-architect] En écoute sur bpmn.prompts.requested...")

    try:
        async for msg in consumer:
            payload = msg.value
            process_id = payload["process_id"]
            prompt = payload["prompt"]

            bpmn_xml = await generate_bpmn_from_llm(prompt)
            now = datetime.now(timezone.utc).isoformat()

            # Mise à jour Atlas -> déclenche automatiquement le stream SSE vers React
            await processes_col.update_one(
                {"_id": process_id},
                {
                    "$set": {"bpmn_xml": bpmn_xml, "status": "BPMN_GENERATED"},
                    "$push": {"events": {"step": "BPMN_GENERATED", "ts": now}},
                },
            )

            # Passage de relais au microservice suivant via Kafka
            await producer.send_and_wait(
                "bpmn.diagrams.generated",
                {
                    "process_id": process_id,
                    "project_key": payload["project_key"],
                    "bpmn_xml": bpmn_xml,
                },
            )
            print(f"[svc-bpmn-architect] BPMN généré pour {process_id}")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    import debugpy; 
    debugpy.breakpoint()
    asyncio.run(consume())