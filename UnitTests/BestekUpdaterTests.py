from unittest import TestCase
from unittest.mock import MagicMock

from BestekUpdater import BestekUpdater


class BestekUpdaterTests(TestCase):
    def test_update_objects_syncs_actief(self):
        connection = MagicMock()
        bestekken = [{
            "uuid": "00e98a45-2f5f-4a01-99f8-88255b9db84b",
            "eDeltaDossiernummer": "VWT/INN/2020/011_MC001W",
            "eDeltaBesteknummer": "VWT/INN/2020/011_MC001W",
            "aannemerNaam": "Dynniq Belgium",
            "actief": False
        }, {
            "uuid": "014b6cc6-9b4b-42d0-9e10-77bcdfce94ce",
            "eDeltaDossiernummer": "INTERN-1834",
            "eDeltaBesteknummer": "EMTG-WHG",
            "aannemerNaam": "EMT WERKHUIS GENT",
            "actief": True
        }]

        BestekUpdater.update_objects(iter(bestekken), connection)

        queries = [call.args[0] for call in connection.cursor.return_value.execute.call_args_list]
        self.assertEqual(2, len(queries))
        self.assertIn("'Dynniq Belgium',False)", queries[0])
        self.assertIn("'EMT WERKHUIS GENT',True)", queries[0])
        self.assertIn("actief = to_update.actief", queries[1])

    def test_update_objects_defaults_actief_to_true(self):
        connection = MagicMock()
        bestekken = [{
            "uuid": "015e46aa-6522-45bc-a570-a0565f51ad7a",
            "nummer": "1M3D8N/12/04",
            "eDeltaDossiernummer": "MDN/04-2",
            "eDeltaBesteknummer": "1M3D8N/12/04",
            "aannemerNaam": "V.S.E. - PAQUE - FABRICOM"
        }]

        BestekUpdater.update_objects(iter(bestekken), connection)

        insert_query = connection.cursor.return_value.execute.call_args_list[0].args[0]
        self.assertIn("'V.S.E. - PAQUE - FABRICOM',True)", insert_query)
