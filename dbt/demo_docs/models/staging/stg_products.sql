select * from (
    values
      (1, 'ASUS Vivobook 15', 'CellphoneS', 15000000),
      (2, 'ASUS Vivobook 15', 'FPT Shop', 14500000),
      (3, 'ASUS Vivobook 15', 'Phong Vu', 14800000),
      (4, 'Lenovo LOQ 15', 'FPT Shop', 21000000),
      (5, 'Lenovo LOQ 15', 'Phong Vu', 20500000)
) as products(product_id, product_name, supplier, price)
