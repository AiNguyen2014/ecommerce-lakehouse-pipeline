import unittest

from rag_document_crawl.warranty_classifier import classify_segment, classify_warranty_document


class WarrantyClassifierTests(unittest.TestCase):
    def test_promo_segments(self):
        self.assertEqual(classify_segment('Mua hàng trả góp lãi suất 0%'), 'promotion')
        self.assertEqual(classify_segment('Giao hàng nhanh 2h và miễn phí giao hàng từ 500.000đ'), 'promotion')
        self.assertEqual(classify_segment('Chi tiết'), 'promotion')
        self.assertEqual(classify_segment('Ưu đãi vàng dành cho khách hàng doanh nghiệp'), 'promotion')

    def test_claim_segments(self):
        self.assertEqual(classify_segment('Bảo hành 24 tháng tại nơi sử dụng'), 'claim')
        self.assertEqual(classify_segment('Pin, Sạc bảo hành 12 tháng. Bảo hành tại nơi sử dụng.'), 'claim')
        self.assertEqual(classify_segment('Đổi mới 30 ngày'), 'claim')
        self.assertEqual(classify_segment('Bảo hành toàn cầu.'), 'claim')

    def test_policy_segment(self):
        self.assertEqual(classify_segment('Bảo hành mở rộng HCare 1+2 250.000đ'), 'policy_scoped')
        self.assertEqual(classify_segment('Dịch vụ bảo hành tận tâm, chuyên nghiệp'), 'policy_scoped')

    def test_group_promotion_only(self):
        doc = {'document_id': 'w-1', 'product_key': 'p1', 'source_name': 'h',
               'text': 'Mua hàng trả góp lãi suất 0% Chi tiết Giao hàng nhanh 2h và miễn phí giao hàng từ 500.000đ Chi tiết'}
        self.assertEqual(classify_warranty_document(doc).group, 'promotion_only')

    def test_group_claim_dominant(self):
        doc = {'document_id': 'w-2', 'product_key': 'p2', 'source_name': 'h',
               'text': 'Bảo hành 24 tháng tại nơi sử dụng. Đổi mới 30 ngày'}
        self.assertEqual(classify_warranty_document(doc).group, 'claim_dominant')

    def test_group_mixed(self):
        doc = {'document_id': 'w-3', 'product_key': 'p3', 'source_name': 'h',
               'text': 'Đổi mới 30 ngày Mua hàng trả góp lãi suất 0% Chi tiết Giao hàng nhanh 2h Chi tiết Ưu đãi vàng Chi tiết'}
        self.assertEqual(classify_warranty_document(doc).group, 'mixed')
    def test_group_insufficient(self):
        doc = {'document_id': 'w-4', 'product_key': 'p4', 'source_name': 'h', 'text': ''}
        self.assertEqual(classify_warranty_document(doc).group, 'insufficient_evidence')

    def test_group_policy_only(self):
        doc = {'document_id': 'w-5', 'product_key': 'p5', 'source_name': 'h',
               'text': 'Bảo hành mở rộng HCare 1+2 250.000đ Dịch vụ bảo hành tận tâm, chuyên nghiệp'}
        self.assertEqual(classify_warranty_document(doc).group, 'policy_only')


if __name__ == '__main__':
    unittest.main()
