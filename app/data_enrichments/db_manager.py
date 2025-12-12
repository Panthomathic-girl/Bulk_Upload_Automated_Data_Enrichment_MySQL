# app/data_enrichments/db_manager.py
import logging
from typing import List, Dict, Optional
import mysql.connector
import numpy as np
from fuzzywuzzy import fuzz
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
class LeadFAISSIndex:
    _connection = None
    @classmethod
    def _get_connection(cls):
        if cls._connection is None or not cls._connection.is_connected():
            cls._connection = mysql.connector.connect(
                host="localhost",
                user="root",
                password="Shalini@227",  # Change to your MySQL root password
                database="leads_db"
            )
        return cls._connection
    @classmethod
    def _record_to_text(cls, record: Dict) -> str:
        """Convert a lead/record dict to a meaningful searchable string"""
        parts = [
            record.get("lead_name", ""),
            record.get("lead_type", ""),
            record.get("website", ""),
            record.get("phone", ""),
            record.get("alternate_phone", ""),
            record.get("address", ""),
            record.get("city", ""),
            record.get("state", ""),
            record.get("country", "")
        ]
        return " | ".join(filter(None, parts))
    @classmethod
    def _normalize_record(cls, record: Dict) -> Dict:
        fields = ['lead_name', 'lead_type', 'website', 'phone', 'alternate_phone', 'address', 'city', 'state', 'country']
        norm = {f: record.get(f, "") for f in fields}
        norm['s_no'] = record.get("s_no")
        return norm
    # ===================== CRUD OPERATIONS =====================
    @classmethod
    def add_records(cls, records: List[Dict]) -> int:
        """Add only new records (skip if s_no already exists)"""
        conn = cls._get_connection()
        cur = conn.cursor()
        added = 0
        for record in records:
            if "s_no" not in record:
                continue
            norm = cls._normalize_record(record)
            sql = """
                INSERT IGNORE INTO leads (s_no, lead_name, lead_type, website, phone, alternate_phone, address, city, state, country)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            values = (
                norm['s_no'], norm['lead_name'], norm['lead_type'], norm['website'],
                norm['phone'], norm['alternate_phone'], norm['address'], norm['city'],
                norm['state'], norm['country']
            )
            cur.execute(sql, values)
            if cur.rowcount > 0:
                added += 1
        conn.commit()
        cur.close()
        logger.info(f"Added {added} new records")
        return added
    @classmethod
    def upsert_records(cls, records: List[Dict]) -> Dict[str, int]:
        """UPDATE-ONLY: Only update existing records by s_no. Do NOT add new ones."""
        conn = cls._get_connection()
        cur = conn.cursor()
        updated = 0
        skipped = 0
        for record in records:
            if "s_no" not in record:
                skipped += 1
                continue
            s_no = record["s_no"]
            cur.execute("SELECT 1 FROM leads WHERE s_no = %s", (s_no,))
            if not cur.fetchone():
                skipped += 1
                continue
            norm = cls._normalize_record(record)
            sql = """
                UPDATE leads SET 
                    lead_name = %s, lead_type = %s, website = %s, phone = %s, 
                    alternate_phone = %s, address = %s, city = %s, state = %s, country = %s
                WHERE s_no = %s
            """
            values = (
                norm['lead_name'], norm['lead_type'], norm['website'],
                norm['phone'], norm['alternate_phone'], norm['address'], norm['city'],
                norm['state'], norm['country'], s_no
            )
            cur.execute(sql, values)
            updated += cur.rowcount
        conn.commit()
        cur.close()
        logger.info(f"Upsert (update-only): {updated} updated, {skipped} skipped (not found or invalid)")
        return {"updated": updated, "skipped": skipped}
    @classmethod
    def get_all_records(cls) -> List[Dict]:
        conn = cls._get_connection()
        cur = conn.cursor()
        cur.execute("SELECT * FROM leads")
        columns = [col[0] for col in cur.description]
        records = [dict(zip(columns, row)) for row in cur.fetchall()]
        cur.close()
        return records
    @classmethod
    def get_by_s_no(cls, s_no: int) -> Optional[Dict]:
        conn = cls._get_connection()
        cur = conn.cursor()
        cur.execute("SELECT * FROM leads WHERE s_no = %s", (s_no,))
        row = cur.fetchone()
        cur.close()
        if not row:
            return None
        columns = [col[0] for col in cur.description]
        return dict(zip(columns, row))
    @classmethod
    def delete_by_s_no(cls, s_no: int) -> bool:
        conn = cls._get_connection()
        cur = conn.cursor()
        cur.execute("DELETE FROM leads WHERE s_no = %s", (s_no,))
        success = cur.rowcount > 0
        conn.commit()
        cur.close()
        if success:
            logger.info(f"Deleted record s_no={s_no}")
        return success
    @classmethod
    def delete_all(cls):
        """Delete everything"""
        conn = cls._get_connection()
        cur = conn.cursor()
        cur.execute("TRUNCATE TABLE leads")
        conn.commit()
        cur.close()
        logger.info("All records and index deleted")
    # ===================== SEARCH =====================
    @classmethod
    def search_similar(cls, query_record: Dict, all_masters: List[Dict], top_k: int = None, threshold: float = 0.75) -> List[Dict]:
        if not all_masters:
            return []
        query_text = cls._record_to_text(query_record)
        if not query_text.strip():
            return []
        results = []
        for master in all_masters:
            rec_text = cls._record_to_text(master)
            if not rec_text.strip():
                continue
            score = fuzz.token_sort_ratio(query_text, rec_text) / 100.0
            if score >= threshold:
                rec = master.copy()
                rec["similarity_score"] = round(float(score) * 100, 2)
                results.append(rec)
        results.sort(key=lambda x: x["similarity_score"], reverse=True)
        return results