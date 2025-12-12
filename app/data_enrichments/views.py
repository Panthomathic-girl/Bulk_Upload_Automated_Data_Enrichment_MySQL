# app/data_enrichments/views.py
from fastapi import APIRouter, HTTPException, Body, Depends
from fastapi.responses import JSONResponse
import logging
from typing import List, Dict
from concurrent.futures import ThreadPoolExecutor
import asyncio
import traceback
from .db_manager import LeadFAISSIndex
router = APIRouter(tags=["Automated Data Enrichment"])
executor = ThreadPoolExecutor(max_workers=10)
BATCH_SIZE = 100
logger = logging.getLogger(__name__)
def _search_one_lead(lead: Dict, all_masters: List[Dict], threshold: float = 0.75) -> Dict:
    """
    Search one lead against ALL master records in MySQL.
    Returns EVERY match with similarity >= threshold (no top_k limit).
    """
    try:
        duplicates = LeadFAISSIndex.search_similar(
            query_record=lead,
            all_masters=all_masters,
            threshold=threshold
            # top_k is removed — we want ALL matches above threshold
        )
        return {
            "input_lead": lead,
            "duplicates_found": len(duplicates),
            "duplicates": duplicates  # Contains ALL matches ≥ 75%
        }
    except Exception as e:
        logger.error(f"Error searching lead {lead.get('s_no', 'unknown')}: {str(e)}\n{traceback.format_exc()}")
        return {
            "input_lead": lead,
            "duplicates_found": 0,
            "duplicates": [],
            "error": f"Search failed: {str(e)}"
        }
# ===================== CRUD ENDPOINTS =====================
@router.post("/records")
async def add_records_batch(records: List[Dict]):
    """Add new records (skip if s_no exists)"""
    count = LeadFAISSIndex.add_records(records)
    return {"status": "success", "added": count}
@router.put("/records")
async def upsert_records(records: List[Dict]):
    if not records:
        raise HTTPException(400, "Records list cannot be empty")
   
    result = LeadFAISSIndex.upsert_records(records)
    return {"status": "success", "message": "Update-only operation completed", **result}
@router.get("/records")
async def fetch_all_records():
    records = LeadFAISSIndex.get_all_records()
    return {"count": len(records), "records": records}
@router.get("/records/{s_no}")
async def fetch_by_s_no(s_no: int):
    record = LeadFAISSIndex.get_by_s_no(s_no)
    if not record:
        raise HTTPException(404, f"Record with s_no={s_no} not found")
    return {"record": record}
@router.delete("/records/{s_no}")
async def delete_by_s_no(s_no: int):
    success = LeadFAISSIndex.delete_by_s_no(s_no)
    if not success:
        raise HTTPException(404, f"Record with s_no={s_no} not found")
    return {"status": "deleted", "s_no": s_no}
@router.delete("/records")
async def delete_all_records():
    LeadFAISSIndex.delete_all()
    return {"status": "all records deleted"}
# ===================== DEDUPLICATION =====================
@router.post("/duplicates")
async def process_deduplication(data: Dict = Body(...)):
    try:
        records = data.get("records", [])
        leads = data.get("leads", [])
        if not isinstance(leads, list) or not leads:
            raise HTTPException(status_code=400, detail="leads list is required")
        added = 0
        if records:
            if not isinstance(records, list):
                raise HTTPException(status_code=400, detail="records must be a list")
            added = LeadFAISSIndex.add_records(records)
        # Get total number of indexed master records
        try:
            all_masters = LeadFAISSIndex.get_all_records()
            total_indexed = len(all_masters)
        except Exception as e:
            logger.error(f"Failed to get indexed count: {str(e)}")
            raise HTTPException(status_code=500, detail="Failed to access master records index")
        if total_indexed == 0:
            raise HTTPException(status_code=400, detail="No master records indexed yet. Use /records/batch first.")
        all_results = []
        total_leads = len(leads)
        total_batches = (total_leads + BATCH_SIZE - 1) // BATCH_SIZE
        loop = asyncio.get_event_loop()
        threshold = 0.75
        for batch_idx in range(0, total_leads, BATCH_SIZE):
            batch = leads[batch_idx:batch_idx + BATCH_SIZE]
            tasks = [
                loop.run_in_executor(executor, _search_one_lead, lead, all_masters, threshold)
                for lead in batch
            ]
            try:
                batch_results = await asyncio.gather(*tasks)
                all_results.extend(batch_results)
            except Exception as e:
                logger.error(f"Error processing batch {batch_idx // BATCH_SIZE + 1}: {str(e)}\n{traceback.format_exc()}")
                # Continue with partial results or fail entirely?
                # Here we continue but mark failed leads
                all_results.extend([
                    {
                        "input_lead": lead,
                        "duplicates_found": 0,
                        "duplicates": [],
                        "error": "Processing failed during similarity search"
                    } for lead in batch
                ])
        return {
            "status": "completed",
            "indexed_master_records": total_indexed,
            "leads_processed": len(leads),
            "total_batches": total_batches,
            "batch_size": BATCH_SIZE,
            "similarity_threshold": 0.75,
            # "note": "All duplicates with similarity >= 75% are returned (top_k = total_indexed + 50)",
            "added_records": added,
            "results": all_results
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Unexpected error in process_deduplication: {str(e)}\n{traceback.format_exc()}")
        raise HTTPException(status_code=500, detail="Internal server error during deduplication")