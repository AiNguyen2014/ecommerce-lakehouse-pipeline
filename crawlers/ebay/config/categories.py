"""Pure-data work units migrated from marketplaces.yaml and keywords.yaml.

This is the runtime inventory. YAML files are retained as migration references.
Secondary markets remain listed but require enabled=True before use.
"""
PRIMARY_MARKETPLACES = ('EBAY_US', 'EBAY_GB', 'EBAY_DE', 'EBAY_AU')
SECONDARY_MARKETPLACES = ('EBAY_FR', 'EBAY_IT', 'EBAY_ES', 'EBAY_NL', 'EBAY_PL', 'EBAY_IE', 'EBAY_AT', 'EBAY_SG')
KEYWORDS = {
    'computer': ('laptop', 'notebook computer', 'desktop computer', 'desktop pc', 'gaming pc',
                 'workstation', 'mini pc', 'all in one computer', 'computer tower'),
    'storage': ('ssd', 'nvme ssd', 'hdd', 'hard drive', 'external hard drive', 'usb flash drive'),
    'memory': ('ram', 'ddr4 ram', 'ddr5 ram', 'laptop ram', 'desktop ram'),
    'components': ('cpu', 'processor', 'motherboard', 'pc case', 'power supply'),
    'display': ('monitor', 'computer monitor', '4k monitor', 'gaming monitor'),
    'peripherals': ('mouse', 'keyboard', 'printer', 'scanner', 'webcam'),
    'networking': ('router', 'wifi router', 'network switch'),
    'power': ('power strip', 'surge protector', 'ups'),
}
CATEGORIES = {
    f"{marketplace.lower()}__{group}__{keyword.replace(' ', '_')}": {
        'name': f'{marketplace} / {group} / {keyword}',
        'api_params': {'q': keyword},
        'marketplace': marketplace,
        'category_group': group,
        'enabled': marketplace in PRIMARY_MARKETPLACES,
        'schedule_tier': 'daily' if marketplace in PRIMARY_MARKETPLACES else 'weekly',
        'max_pages': None,
        'priority': 10,
    }
    for marketplace in PRIMARY_MARKETPLACES + SECONDARY_MARKETPLACES
    for group, keywords in KEYWORDS.items()
    for keyword in keywords
}
