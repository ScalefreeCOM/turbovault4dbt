import sqlite3
import tempfile
import unittest
from pathlib import Path

from backend.procs.sqlite3 import hub, link, stage


class HubPaddingTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript('''
            CREATE TABLE source_data (Source_Table_Identifier, Source_System, Source_Object,
                Source_Table_Physical_Name, Source_Schema_Physical_Name, Group_Name,
                Static_Part_of_Record_Source_Column, Record_Source_Column, Load_Date_Column);
            INSERT INTO source_data VALUES
                ('crm', 'src', 'crm', 'crm', 'raw', 'crm', 'crm', 'crm', 'ldts'),
                ('erp', 'src', 'erp', 'erp', 'raw', 'erp', 'erp', 'erp', 'ldts');

            CREATE TABLE standard_hub (Hub_Identifier, Source_Table_Identifier,
                Target_Hub_Table_Physical_Name, Target_Primary_Key_Physical_Name,
                Target_Role_Primary_Key_Physical_Name, Business_Key_Physical_Name,
                Source_Column_Physical_Name, Target_Column_Sort_Order TEXT, Group_Name, Is_Primary_Source);
            INSERT INTO standard_hub VALUES
                ('customer', 'crm', 'hub_customer', 'hk_customer', NULL, 'customer_id', 'crm_id', 1, 'crm', '1'),
                ('customer', 'erp', 'hub_customer', 'hk_customer', NULL, 'customer_id', 'erp_id', 1, 'erp', '0'),
                ('customer', 'erp', 'hub_customer', 'hk_customer', NULL, 'company', 'company_id', 2, 'erp', '0'),
                ('store', 'crm', 'hub_store', 'hk_store', NULL, 'store_id', 'store_id', 1, 'crm', '1'),
                ('phone', 'crm', 'hub_phone', 'hk_phone', NULL, 'extension', 'extension', 1, 'crm', '0'),
                ('phone', 'erp', 'hub_phone', 'hk_phone', NULL, 'extension', 'short_number', 1, 'erp', '1'),
                ('phone', 'erp', 'hub_phone', 'hk_phone', NULL, 'area', 'area_code', 2, 'erp', '1');

            CREATE TABLE standard_link (Source_Table_Identifier, Source_Column_Physical_Name,
                Target_Primary_Key_Physical_Name, Hub_Primary_Key_Physical_Name, Target_Column_Sort_Order,
                Prejoin_Target_Column_Alias, Prejoin_Extraction_Column_Name, Prejoin_Table_Identifier,
                Prejoin_Table_Column_Name, Link_Identifier, Target_Column_Physical_Name);
            INSERT INTO standard_link VALUES
                ('crm', 'crm_id', 'hk_sale', 'hk_customer', 1, NULL, NULL, NULL, NULL, 'sale', 'hk_customer');
            CREATE TABLE non_historized_link AS SELECT *, NULL AS Hub_Identifier FROM standard_link WHERE 0;
            CREATE TABLE standard_satellite (Target_Satellite_Table_Physical_Name, Source_Column_Physical_Name,
                Source_Table_Identifier, Target_Column_Sort_Order);
            CREATE TABLE multiactive_satellite AS SELECT * FROM standard_satellite;
            CREATE TABLE non_historized_satellite AS SELECT * FROM standard_satellite;
        ''')
        self.cursor = self.db.cursor()

    def test_padding_is_staged_and_projected_without_changing_hash_inputs(self):
        original_hashes = stage.gen_hashed_columns(self.cursor, 'hd_', 'src', 'crm')
        original_link_sources = link.generate_source_models(self.cursor, 'sale')
        self.db.executescript('''
            ALTER TABLE standard_hub ADD COLUMN Synthetic_Bk_Position TEXT;
            UPDATE standard_hub SET Synthetic_Bk_Position = '0';
            INSERT INTO standard_hub VALUES
                ('customer', 'crm', 'hub_customer', 'hk_customer', NULL, 'company', '__padding_2', 10, 'crm', '1', '2'),
                ('phone', 'crm', 'hub_phone', 'hk_phone', NULL, 'area', '__padding_2', 10, 'crm', '0', '2');
        ''')

        with tempfile.TemporaryDirectory() as output:
            data = self.generation_data(output)
            stage.generate_stage(data)
            hub.generate_hub(data)
            hub.generate_hub(dict(data, source_object='erp'))
            stage_model = Path(output, 'stg_crm.sql').read_text()
            hub_model = Path(output, 'hub_customer.sql').read_text()
            store_model = Path(output, 'hub_store.sql').read_text()
            phone_model = Path(output, 'hub_phone.sql').read_text()

        self.assertIn("missing_columns:\n  __padding_2: '{{ dbt.type_string() }}'\n", stage_model)
        self.assertEqual(stage_model.count('__padding_2'), 1)
        self.assertEqual(stage.gen_hashed_columns(self.cursor, 'hd_', 'src', 'crm'), original_hashes)
        self.assertEqual(link.generate_source_models(self.cursor, 'sale'), original_link_sources)
        self.assertIn("business_keys: \n  - 'customer_id'\n  - 'company'", hub_model)
        self.assertIn("- name: stg_crm\n    bk_columns: \n      - 'crm_id'\n      - '__padding_2'", hub_model)
        self.assertIn("- name: stg_erp\n    bk_columns: \n      - 'erp_id'\n      - 'company_id'", hub_model)
        self.assertIn("on_schema_change='append_new_columns'", hub_model)
        self.assertIn("on_schema_change='append_new_columns'", phone_model)
        self.assertNotIn('on_schema_change', store_model)
        self.assertEqual(stage.gen_missing_columns(self.cursor, 'src', 'erp'), '')

    def test_legacy_metadata_can_generate_models(self):
        with tempfile.TemporaryDirectory() as output:
            data = self.generation_data(output)
            stage.generate_stage(data)
            hub.generate_hub(data)
            self.assertNotIn('missing_columns', Path(output, 'stg_crm.sql').read_text())
            self.assertNotIn('on_schema_change', Path(output, 'hub_store.sql').read_text())
            self.assertIn("bk_columns: 'store_id'", Path(output, 'hub_store.sql').read_text())

    def generation_data(self, output):
        return dict(cursor=self.cursor, source='src_crm', source_name='src', source_object='crm',
                    model_path=output, generated_timestamp='', stage_default_schema='stage',
                    rdv_default_schema='rdv', hashdiff_naming='hd_', console_outputs=False)
