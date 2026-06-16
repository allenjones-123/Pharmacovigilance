import os
import logging
from typing import List, Set
from pipeline import extract_signals_with_ai

logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - [%(levelname)s] - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# =====================================================================
# THE GOLDEN TEST SET: Human-Verified Ground Truth Dataset
# =====================================================================
GOLDEN_DATASET = [
    {
        "text": "Patient was administered 50mg of CorVila. Within forty minutes, she experienced a sudden skin rash and severe vertigo.",
        "expected_drug": "corvila",
        "expected_symptoms": {"skin rash", "vertigo"}
    },
    {
        "text": "We increased the daily dose of Alzira. The subject contacted the clinic shortly after complaining of a throbbing migraine.",
        "expected_drug": "alzira",
        "expected_symptoms": {"throbbing migraine"}
    },
    {
        "text": "The oncology team monitored the patient on OncoXel. Notable secondary complications included severe hair loss and general nausea.",
        "expected_drug": "oncoxel",
        "expected_symptoms": {"hair loss", "general nausea"}
    }
]

def calculate_metrics(predicted: Set[str], expected: Set[str]):
    """
    Calculates precision, recall, and F1 score using substring matching
    to prevent strict keyword penalties for descriptive modifiers.
    """
    if not predicted or not expected:
        return 0.0, 0.0, 0.0
        
    true_positives = 0
    
    # Check for substring matches across predicted and expected sets
    for exp in expected:
        for pred in predicted:
            if exp in pred or pred in exp:
                true_positives += 1
                break # Move to next expected symptom once matched
                
    precision = true_positives / len(predicted)
    recall = true_positives / len(expected)
    
    if (precision + recall) == 0:
        return 0.0, 0.0, 0.0
        
    f1_score = 2 * (precision * recall) / (precision + recall)
    return precision, recall, f1_score

def run_llmops_evaluation():
    """Iterates through our test set, queries the extractor, and outputs a quality diagnostic report."""
    logging.info(f"🧪 Beginning LLMOps Quality Assessment on {len(GOLDEN_DATASET)} Golden Reference cases...")
    
    total_precision = 0.0
    total_recall = 0.0
    total_f1 = 0.0
    matched_drugs = 0
    
    for index, case in enumerate(GOLDEN_DATASET):
        logging.info(f"Evaluating Case Reference Model Matrix [{index + 1}]...")
        
        # Trigger the live extraction framework layer
        extracted_report = extract_signals_with_ai(case["text"])
        
        if not extracted_report:
            logging.warning(f"Case [{index + 1}] returned empty payload. Skipping calculations.")
            continue
            
        # 1. Standardize text strings to ensure parsing accuracy
        pred_drug = extracted_report.drug_name.strip().lower()
        pred_symptoms = {ae.symptom.strip().lower() for ae in extracted_report.adverse_events}
        
        # 2. Score Drug Match
        if pred_drug == case["expected_drug"]:
            matched_drugs += 1
            
        # 3. Score Symptoms (Entity Mapping precision/recall calculation)
        precision, recall, f1 = calculate_metrics(pred_symptoms, case["expected_symptoms"])
        
        total_precision += precision
        total_recall += recall
        total_f1 += f1
        
        logging.info(f"➔ Case Result -> Precision: {precision:.2f} | Recall: {recall:.2f} | F1: {f1:.2f}")

    # =====================================================================
    # METRIC AGGREGATION & REPORT OUT
    # =====================================================================
    dataset_size = len(GOLDEN_DATASET)
    avg_precision = total_precision / dataset_size
    avg_recall = total_recall / dataset_size
    avg_f1 = total_f1 / dataset_size
    drug_accuracy = (matched_drugs / dataset_size) * 100
    
    print("\n" + "="*60)
    print("🛡️  AEGISMED AUTOMATED LLMOPS PERFORMANCE AUDIT REPORT")
    print("="*60)
    print(f"Target Model Evaluated    : llama-3.1-8b-instant")
    print(f"Total Test Cases Run     : {dataset_size}")
    print("-"*60)
    print(f"Drug Extraction Accuracy : {drug_accuracy:.1f}%")
    print(f"Average System Precision : {avg_precision * 100:.1f}%")
    print(f"Average System Recall    : {avg_recall * 100:.1f}%")
    print(f"GLOBAL SYSTEM F1-SCORE   : {avg_f1 * 100:.1f}%")
    print("="*60)
    
    if avg_f1 >= 0.85:
        print("✅ PERFORMANCE STATUS: COMPLIANT (Meets medical registry accuracy thresholds)")
    else:
        print("❌ PERFORMANCE STATUS: NON-COMPLIANT (F1-score below target safety index threshold)")
    print("="*60 + "\n")

if __name__ == "__main__":
    run_llmops_evaluation()