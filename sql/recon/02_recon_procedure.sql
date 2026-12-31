-- Procedure đối soát giữa các tầng: Nguồn <-> Mirror <-> C360 (Đề Phần 3 mục 1).
-- Tạo / cập nhật bằng user DHUB (sau 01_recon_tables.sql):
--   docker exec -i -e NLS_LANG=.AL32UTF8 oracle sqlplus dhub/<DST_PASSWORD>@//localhost:1521/FREEPDB1 @/opt/sql/recon/02_recon_procedure.sql
-- Chạy: EXEC DHUB.RECON_CHAY            (mặc định lấy 1000 người nhiều hộ làm mẫu)
--        EXEC DHUB.RECON_CHAY(p_so_mau => 200)
-- Xem kết quả lần mới nhất:
--   SELECT * FROM DHUB.RECON_KET_QUA WHERE RUN_ID = (SELECT MAX(ID) FROM DHUB.RECON_RUN) AND KET_QUA <> 'DAT'
--
-- 3 nhóm kiểm tra, mỗi chỉ tiêu ghi 1 dòng vào RECON_KET_QUA:
--   1. NGUON_MIRROR : số dòng tổng + theo từng mã tỉnh; độ trễ (thay đổi cũ nhất chưa sang Mirror);
--                     nội dung từng dòng, đủ mọi cột của Mirror
--   2. MIRROR_C360  : số công dân hợp lệ = số dòng C360; mẫu người nhiều hộ lấy đúng dòng mới nhất,
--                     không còn người đã bị xóa / bị loại trên C360; nội dung từng người, đủ mọi cột;
--                     không có hồ sơ lỗi đang bị tách khỏi Queue; bảng tổng hợp của dashboard khớp C360;
--                     danh sách đã xóa của API 4 không chứa người đang có trên C360
--   3. CHAT_LUONG   : số dòng sạch hoàn toàn, số dòng dính từng cờ (chỉ thống kê)
--
-- Độc lập với C360: kiểm tra 2 không dùng lại view 04 / 05, bộ lọc và thứ tự chọn dòng viết lại
-- theo nguyên văn Đề; dùng lại view thì view sai, đối soát cũng sai theo và vẫn báo khớp.
-- Riêng NOI_DUNG của nhóm 2 so với view 05: chỉ tiêu này tìm người mà C360 chưa cập nhật theo Mirror
-- (mất thay đổi trên đường đi), không kiểm quy tắc chuẩn hóa.
--
-- Mỗi câu INSERT ... SELECT đọc nguồn và đích trong cùng 1 câu lệnh nên Oracle cho cùng 1 thời điểm
-- đọc (read consistency), 2 số đếm so với nhau công bằng. Giữa các câu lệnh thì không:
-- CDC / Near Real-time đang chạy có thể làm lệch tạm thời; chạy lại sau 1-2 phút để phân biệt
-- lệch thật với trễ.

-- Các dòng (MA_CD, MA_HO_GD) có nội dung khác nhau giữa nguồn và Mirror, hoặc chỉ có ở 1 bên.
-- Dòng nguồn tính 1, dòng Mirror tính -1, gộp theo mọi cột: tổng khác 0 là khác. Mỗi bảng đọc 1 lần (MINUS hai
-- chiều phải đọc 2 lần). GROUP BY coi NULL = NULL. DISTINCT: dòng khác nội dung có mặt ở cả 2 bên, đếm 1 lần.
-- Mã hộ để trống ở nguồn thì Mirror ghi '-' (docker/connect/ThayGiaTriTrong.java, jobs/full_load.py).
CREATE OR REPLACE VIEW DHUB.V_RECON_KHAC_MIRROR AS
SELECT DISTINCT MA_CD, MA_HO_GD
FROM  (SELECT MA_CD, MA_HO_GD
       FROM  (SELECT MA_CD, NVL(MA_HO_GD, '-') AS MA_HO_GD, HO_TEN, GIOI_TINH, NGAY_SINH, SO_CMTND, PHONE_NUMBER,
                     MA_TINH, MA_XA, QUOC_TICH, IS_ALIVE, CREATED_DATE, MODIFY_DATE, TYPEID, MA_TINH_KS, MA_XA_KS,
                     ID, MA_CD_OLD, TRANG_THAI_DUYET, DM_DAN_TOC_ID, MA_TINH_LH, MA_XA_LH, SO_CCCD,
                     1 AS BEN
              FROM   VSS.VSS_HO_GD_NHANKHAU
              UNION ALL
              SELECT MA_CD, MA_HO_GD, HO_TEN, GIOI_TINH, NGAY_SINH, SO_CMTND, PHONE_NUMBER,
                     MA_TINH, MA_XA, QUOC_TICH, IS_ALIVE, CREATED_DATE, MODIFY_DATE, TYPEID, MA_TINH_KS, MA_XA_KS,
                     ID, MA_CD_OLD, TRANG_THAI_DUYET, DM_DAN_TOC_ID, MA_TINH_LH, MA_XA_LH, SO_CCCD,
                     -1
              FROM   DHUB.MIR_VSS_HO_GD_NHANKHAU)
       GROUP  BY MA_CD, MA_HO_GD, HO_TEN, GIOI_TINH, NGAY_SINH, SO_CMTND, PHONE_NUMBER, MA_TINH, MA_XA,
                 QUOC_TICH, IS_ALIVE, CREATED_DATE, MODIFY_DATE, TYPEID, MA_TINH_KS, MA_XA_KS, ID, MA_CD_OLD,
                 TRANG_THAI_DUYET, DM_DAN_TOC_ID, MA_TINH_LH, MA_XA_LH, SO_CCCD
       HAVING SUM(BEN) <> 0);

SHOW ERRORS VIEW DHUB.V_RECON_KHAC_MIRROR


CREATE OR REPLACE PROCEDURE DHUB.RECON_CHAY (p_so_mau IN NUMBER DEFAULT 1000) AS
    v_run   NUMBER;
    v_lech  NUMBER;
    v_loi   VARCHAR2(2000);
BEGIN
    INSERT INTO DHUB.RECON_RUN (BAT_DAU) VALUES (SYSDATE) RETURNING ID INTO v_run;

    -- 1. Nguồn <-> Mirror: số dòng tổng và theo từng mã tỉnh (mã như nguồn ghi, kể cả mã bẩn)
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    WITH n AS (SELECT NVL(MA_TINH, '(trong)') AS K, COUNT(*) AS C
               FROM VSS.VSS_HO_GD_NHANKHAU GROUP BY NVL(MA_TINH, '(trong)')),
         m AS (SELECT NVL(MA_TINH, '(trong)') AS K, COUNT(*) AS C
               FROM DHUB.MIR_VSS_HO_GD_NHANKHAU GROUP BY NVL(MA_TINH, '(trong)')),
         t AS (SELECT NVL(n.K, m.K) AS K, NVL(n.C, 0) AS CN, NVL(m.C, 0) AS CM
               FROM n FULL OUTER JOIN m ON m.K = n.K)
    SELECT v_run, 'NGUON_MIRROR', 'SO_DONG', K, CN, CM, CASE WHEN CN = CM THEN 'DAT' ELSE 'LECH' END
    FROM (SELECT 'TONG' AS K, SUM(CN) AS CN, SUM(CM) AS CM FROM t
          UNION ALL
          SELECT K, CN, CM FROM t);

    -- Độ trễ: sửa CCCD không đổi số dòng, nên chỉ đếm dòng thì không thấy CDC đang dừng.
    -- GIA_TRI_2 = số giây thay đổi cũ nhất chưa sang Mirror đã phải chờ (0 = theo kịp).
    -- Bỏ qua MODIFY_DATE ở tương lai: 1 dòng như vậy sang Mirror rồi thì 2 mốc MAX luôn bằng nhau, che mất trễ.
    -- Không lấy hiệu 2 mốc MAX: Mirror im lặng từ hôm qua thì hiệu đó ra cả chục nghìn giây dù
    -- thay đổi mới chỉ vừa chờ 1 phút.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    SELECT v_run, 'NGUON_MIRROR', 'DO_TRE_GIAY', 'TONG', 0,
           CASE WHEN n.MX > NVL(m.MX, n.MX - 1) THEN
               ROUND((SYSDATE - (SELECT MIN(x.MODIFY_DATE) FROM VSS.VSS_HO_GD_NHANKHAU x
                                 WHERE x.MODIFY_DATE > NVL(m.MX, x.MODIFY_DATE - 1)
                                   AND x.MODIFY_DATE <= SYSDATE)) * 86400)
           ELSE 0 END,
           CASE WHEN n.MX <= NVL(m.MX, n.MX - 1) THEN 'DAT' ELSE 'LECH' END,
           'MODIFY_DATE moi nhat: nguon ' || TO_CHAR(n.MX, 'DD/MM HH24:MI:SS')
           || ', Mirror ' || TO_CHAR(m.MX, 'DD/MM HH24:MI:SS')
    FROM (SELECT MAX(MODIFY_DATE) AS MX FROM VSS.VSS_HO_GD_NHANKHAU WHERE MODIFY_DATE <= SYSDATE) n,
         (SELECT MAX(MODIFY_DATE) AS MX FROM DHUB.MIR_VSS_HO_GD_NHANKHAU WHERE MODIFY_DATE <= SYSDATE) m;

    -- Nội dung từng dòng, đủ 23 cột. Số dòng bằng nhau và MODIFY_DATE mới nhất đã theo kịp vẫn chưa đủ:
    -- 1 thay đổi bị mất rồi thay đổi sau vẫn sang bình thường thì 2 chỉ tiêu trên đều đạt.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    SELECT v_run, 'NGUON_MIRROR', 'NOI_DUNG', 'TONG', 0, COUNT(*),
           CASE WHEN COUNT(*) = 0 THEN 'DAT' ELSE 'LECH' END,
           CASE WHEN COUNT(*) > 0 THEN SUBSTR('Vi du: ' || LISTAGG(CASE WHEN STT <= 20 THEN MA_CD END, ', ')
                                                WITHIN GROUP (ORDER BY MA_CD), 1, 500) END
    FROM  (SELECT MA_CD, ROW_NUMBER() OVER (ORDER BY MA_CD) AS STT FROM DHUB.V_RECON_KHAC_MIRROR);

    -- 2a. Số công dân hợp lệ duy nhất trên Mirror = số dòng C360 (công thức nguyên văn Đề)
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    SELECT v_run, 'MIRROR_C360', 'SO_CONG_DAN', 'TONG', m.C, c.C,
           CASE WHEN m.C = c.C THEN 'DAT' ELSE 'LECH' END
    FROM (SELECT COUNT(DISTINCT MA_CD) AS C FROM DHUB.MIR_VSS_HO_GD_NHANKHAU
          WHERE  NVL(UPPER(TRIM(TYPEID)), 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
            AND  NVL(TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)) m,
         (SELECT COUNT(*) AS C FROM DHUB.C360_THONG_TIN_CA_NHAN) c;

    -- 2b. Mẫu người nhiều hộ: C360 phải lấy đúng dòng hợp lệ có MODIFY_DATE mới nhất
    -- So: dòng được chọn (ID, MA_HO_GD) và các giá trị gốc lấy từ dòng đó (địa chỉ, ngày sinh, giấy tờ).
    -- DECODE(a, b, 1, 0) = 1 coi NULL = NULL là bằng nhau.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    WITH mau AS (
        -- Người có >= 2 hộ, tính cả dòng bị loại: mẫu có cả ca khó (dòng mới nhất bị lọc -> phải
        -- lùi về dòng cũ; không còn dòng hợp lệ -> phải vắng mặt trên C360).
        -- Ngẫu nhiên: mỗi lần chạy xét một nhóm người khác, nhiều lần chạy phủ được nhiều người hơn.
        SELECT MA_CD FROM DHUB.MIR_VSS_HO_GD_NHANKHAU
        GROUP  BY MA_CD
        HAVING COUNT(DISTINCT MA_HO_GD) >= 2
        ORDER  BY DBMS_RANDOM.VALUE
        FETCH  FIRST p_so_mau ROWS ONLY
    ),
    moi_nhat AS (
        SELECT * FROM (
            SELECT m.*, REGEXP_REPLACE(m.SO_CCCD, '[^[:alnum:]]', '') AS CCCD, ROW_NUMBER() OVER (
                       PARTITION BY m.MA_CD
                       -- ngày sửa từ ngày mai trở đi coi như không có ngày sửa
                       ORDER BY CASE WHEN m.MODIFY_DATE < TRUNC(SYSDATE) + 1 THEN m.MODIFY_DATE END
                                    DESC NULLS LAST,
                                m.CREATED_DATE DESC NULLS LAST,
                                m.ID DESC NULLS LAST) AS RN
            FROM   DHUB.MIR_VSS_HO_GD_NHANKHAU m
            WHERE  m.MA_CD IN (SELECT MA_CD FROM mau)
              AND  NVL(UPPER(TRIM(m.TYPEID)), 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
              AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4))
        WHERE RN = 1
    ),
    so AS (
        SELECT s.MA_CD,
               CASE WHEN e.MA_CD IS NULL AND c.MA_CD IS NULL THEN 1
                    WHEN e.MA_CD IS NULL OR  c.MA_CD IS NULL THEN 0
                    WHEN DECODE(c.ID, e.ID, 1, 0) = 1
                     AND DECODE(c.MA_HO_GD, NULLIF(e.MA_HO_GD, '-'), 1, 0) = 1
                     AND DECODE(c.MA_TINH_GOC, e.MA_TINH, 1, 0) = 1
                     AND DECODE(c.MA_XA_GOC, e.MA_XA, 1, 0) = 1
                     AND DECODE(c.NGAY_SINH_GOC, e.NGAY_SINH, 1, 0) = 1
                     AND DECODE(c.SO_CMTND_GOC, e.SO_CMTND, 1, 0) = 1
                     -- dòng mới nhất có CCCD hợp lệ (12 số, 3 số đầu khác 000, số thứ 4 từ 0 đến 3, không phải
                     -- 1 số lặp lại 12 lần) thì C360 phải mang đúng số đó.
                     -- NVL: REGEXP_LIKE(NULL) là "không biết", NOT của nó cũng "không biết" -> người
                     -- không có CCCD bị tính nhầm là không khớp.
                     AND (NOT REGEXP_LIKE(NVL(e.CCCD, '-'), '^[0-9]{3}[0-3][0-9]{8}$')
                          OR REGEXP_LIKE(e.CCCD, '^000|^([0-9])\1{11}$')
                          OR c.SO_DINH_DANH = e.CCCD)
                    THEN 1 ELSE 0 END AS KHOP
        FROM   mau s
        LEFT   JOIN moi_nhat e ON e.MA_CD = s.MA_CD
        LEFT   JOIN DHUB.C360_THONG_TIN_CA_NHAN c ON c.MA_CD = s.MA_CD
    )
    SELECT v_run, 'MIRROR_C360', 'NHIEU_HO_MAU', 'MAU', COUNT(*), NVL(SUM(KHOP), 0),
           CASE WHEN COUNT(*) = NVL(SUM(KHOP), 0) THEN 'DAT' ELSE 'LECH' END,
           -- danh sách có thể dài hơn 4000 ký tự (giới hạn chuỗi): cắt trước rồi mới nối chữ vào
           CASE WHEN COUNT(*) > NVL(SUM(KHOP), 0) THEN
               'Khong khop: ' || SUBSTR(LISTAGG(CASE WHEN KHOP = 0 THEN MA_CD END, ', ' ON OVERFLOW TRUNCATE)
                                        WITHIN GROUP (ORDER BY MA_CD), 1, 480)
           END
    FROM   so;

    -- 2c. Không còn người trên C360 mà Mirror không còn dòng hợp lệ (bị xóa hết / bị loại)
    -- Cùng với 2a (2 số bằng nhau) -> tập người 2 bên trùng khớp hoàn toàn.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    -- Đếm đủ mọi mã còn sót, chỉ lấy 20 mã đầu làm ví dụ
    SELECT v_run, 'MIRROR_C360', 'CON_SOT', 'TONG', 0, COUNT(*),
           CASE WHEN COUNT(*) = 0 THEN 'DAT' ELSE 'LECH' END,
           CASE WHEN COUNT(*) > 0 THEN SUBSTR('Vi du: ' || LISTAGG(CASE WHEN STT <= 20 THEN MA_CD END, ', ')
                                                WITHIN GROUP (ORDER BY MA_CD), 1, 500) END
    FROM  (SELECT c.MA_CD, ROW_NUMBER() OVER (ORDER BY c.MA_CD) STT
           FROM   DHUB.C360_THONG_TIN_CA_NHAN c
           WHERE NOT EXISTS (
                 SELECT 1 FROM DHUB.MIR_VSS_HO_GD_NHANKHAU m
                 WHERE  m.MA_CD = c.MA_CD
                   AND  NVL(UPPER(TRIM(m.TYPEID)), 'ZZ') NOT IN ('GT', 'GM', 'GG', 'GK')
                   AND  NVL(m.TRANG_THAI_DUYET, 0) NOT IN (1, 3, 4)));

    -- 2d. Nội dung từng người, đủ mọi cột: người có trên view 05 mà C360 thiếu hoặc khác giá trị nào đó.
    -- Chiều ngược lại (C360 thừa người) đã có 2c.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    WITH khac AS (
        -- view 05 trả đúng tên và thứ tự cột của bảng C360, trừ SYNC_DATE
        SELECT * FROM DHUB.V_C360_CHUAN_HOA
        MINUS
        SELECT MA_CD, MA_CD_OLD, MA_HO_GD, ID, HO_TEN, HO_TEN_KHONG_DAU, GIOI_TINH, IS_ALIVE,
               NGAY_SINH, NGAY_SINH_GOC, SO_DINH_DANH, SO_CMTND_GOC, SO_DIEN_THOAI,
               MA_DAN_TOC, TEN_DAN_TOC, MA_QUOC_TICH, TEN_QUOC_TICH,
               MA_TINH, MA_XA, MA_TINH_GOC, MA_XA_GOC,
               MA_TINH_LH, MA_XA_LH, MA_TINH_LH_GOC, MA_XA_LH_GOC,
               MA_TINH_KS, MA_XA_KS, MA_TINH_KS_GOC, MA_XA_KS_GOC, DQ_FLAGS
        FROM   DHUB.C360_THONG_TIN_CA_NHAN
    )
    SELECT v_run, 'MIRROR_C360', 'NOI_DUNG', 'TONG', 0, COUNT(*),
           CASE WHEN COUNT(*) = 0 THEN 'DAT' ELSE 'LECH' END,
           CASE WHEN COUNT(*) > 0 THEN SUBSTR('Vi du: ' || LISTAGG(CASE WHEN STT <= 20 THEN MA_CD END, ', ')
                                                WITHIN GROUP (ORDER BY MA_CD), 1, 500) END
    FROM  (SELECT MA_CD, ROW_NUMBER() OVER (ORDER BY MA_CD) AS STT FROM khac);

    -- 2e. Hồ sơ lỗi đang bị tách khỏi Queue (10_near_real_time.sql): C360 của những người này chưa cập nhật
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA, GHI_CHU)
    SELECT v_run, 'MIRROR_C360', 'HO_SO_LOI', 'TONG', 0, COUNT(*),
           CASE WHEN COUNT(*) = 0 THEN 'DAT' ELSE 'LECH' END,
           CASE WHEN COUNT(*) > 0 THEN SUBSTR('Vi du: ' || LISTAGG(CASE WHEN STT <= 20 THEN MA_CD END, ', ')
                                                WITHIN GROUP (ORDER BY MA_CD), 1, 500) END
    FROM  (SELECT MA_CD, ROW_NUMBER() OVER (ORDER BY MA_CD) AS STT FROM DHUB.C360_QUEUE_LOI);

    -- 2f. Bảng tổng hợp của dashboard: số ô có số đếm khác với đếm lại C360 (kể cả ô thừa, ô âm)
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    WITH dan_cu AS (
        SELECT MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO
        FROM  (SELECT MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO, COUNT(*) AS SL
               FROM   DHUB.V_C360_TH_KHOA
               GROUP  BY MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO
               UNION ALL
               SELECT MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO, -SO_NGUOI
               FROM   DHUB.C360_TH_DAN_CU)
        GROUP  BY MA_TINH, MA_XA, NHOM_TUOI, GIOI_TINH, TINH_TRANG_SONG, LOAI_GIAY_TO
        HAVING SUM(SL) <> 0
    ),
    dq AS (
        SELECT MA_TINH, DQ_FLAGS
        FROM  (SELECT MA_TINH, DQ_FLAGS, COUNT(*) AS SL FROM DHUB.V_C360_TH_KHOA GROUP BY MA_TINH, DQ_FLAGS
               UNION ALL
               SELECT MA_TINH, DQ_FLAGS, -SO_NGUOI FROM DHUB.C360_TH_DQ)
        GROUP  BY MA_TINH, DQ_FLAGS
        HAVING SUM(SL) <> 0
    )
    SELECT v_run, 'MIRROR_C360', 'BANG_TONG_HOP', PHAM_VI, 0, SO_O, CASE WHEN SO_O = 0 THEN 'DAT' ELSE 'LECH' END
    FROM  (SELECT 'DAN_CU' AS PHAM_VI, COUNT(*) AS SO_O FROM dan_cu
           UNION ALL
           SELECT 'DQ', COUNT(*) FROM dq);

    -- 2g. Danh sách đã xóa của API 4: không ai vừa nằm trong đó vừa có trên C360
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    SELECT v_run, 'MIRROR_C360', 'DA_XOA', 'TONG', 0, COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'DAT' ELSE 'LECH' END
    FROM   DHUB.C360_DA_XOA d
    JOIN   DHUB.C360_THONG_TIN_CA_NHAN c ON c.MA_CD = d.MA_CD;

    -- 3. Chất lượng: số dòng sạch hoàn toàn và số dòng dính từng cờ (chỉ thống kê)
    -- GIA_TRI_1 = tổng số dòng C360, GIA_TRI_2 = số dòng của chỉ tiêu.
    -- Đếm C360 1 lần theo chuỗi cờ rồi tách từng cờ. Không lấy số có sẵn của C360_TH_DQ (đang được kiểm ở 2f).
    -- So khớp cả mã cờ (';X;') để 'XA_KHONG_MAP' không khớp nhầm vào chuỗi khác.
    INSERT INTO DHUB.RECON_KET_QUA (RUN_ID, NHOM, CHI_TIEU, PHAM_VI, GIA_TRI_1, GIA_TRI_2, KET_QUA)
    WITH g AS (
        SELECT DQ_FLAGS, COUNT(*) AS SL FROM DHUB.C360_THONG_TIN_CA_NHAN GROUP BY DQ_FLAGS
    )
    SELECT v_run, 'CHAT_LUONG', 'SACH_HOAN_TOAN', 'TONG', NVL(SUM(SL), 0),
           NVL(SUM(CASE WHEN DQ_FLAGS IS NULL THEN SL END), 0), 'THONG_KE'
    FROM   g
    UNION ALL
    SELECT v_run, 'CHAT_LUONG', 'CO_LOI', f.CO, NVL(SUM(g.SL), 0),
           NVL(SUM(CASE WHEN INSTR(';' || g.DQ_FLAGS || ';', ';' || f.CO || ';') > 0 THEN g.SL END), 0), 'THONG_KE'
    FROM  (SELECT COLUMN_VALUE AS CO FROM TABLE(SYS.ODCIVARCHAR2LIST(
               'TINH_KHONG_MAP', 'XA_KHONG_MAP', 'XA_MO_HO', 'TINH_LECH_XA', 'NGAY_SINH_LOI',
               'SDT_LOI', 'KHONG_SO_DINH_DANH', 'QUOC_TICH_KHONG_MAP', 'DAN_TOC_KHONG_MAP'))) f
    LEFT   JOIN g ON 1 = 1
    GROUP  BY f.CO;

    SELECT COUNT(*) INTO v_lech FROM DHUB.RECON_KET_QUA WHERE RUN_ID = v_run AND KET_QUA = 'LECH';
    UPDATE DHUB.RECON_RUN
    SET    KET_THUC = SYSDATE, KET_QUA = CASE WHEN v_lech = 0 THEN 'DAT' ELSE 'LECH' END
    WHERE  ID = v_run;
    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        v_loi := SUBSTR(SQLERRM, 1, 2000);
        ROLLBACK;
        INSERT INTO DHUB.RECON_RUN (BAT_DAU, KET_THUC, KET_QUA, LOI)
        VALUES (SYSDATE, SYSDATE, 'LOI', v_loi);
        COMMIT;
        RAISE;
END RECON_CHAY;
/

SHOW ERRORS PROCEDURE DHUB.RECON_CHAY


-- Nạp bù Mirror cho các mã mà NGUON_MIRROR / NOI_DUNG báo LECH, chạy tay:
--   SET SERVEROUTPUT ON
--   EXEC DHUB.MIRROR_NAP_BU
-- Cần khi hai người trong cùng hộ đổi chéo mã cho nhau, hoặc gộp hồ sơ trùng. Debezium tách việc đổi mã thành
-- xóa khóa cũ + thêm khóa mới, từng dòng một; lệnh xóa của dòng sau xóa luôn dòng mà dòng trước vừa thêm.
--
-- So 2 lần cách nhau p_cho_giay, chỉ nạp mã lệch ở cả 2 lần: lần đầu có thể chỉ là CDC chưa kịp.
-- Lệch quá p_toi_da mã thì không phải ca này (CDC đang dừng / mất thay đổi): báo lỗi, chạy lại DAG c360_khoi_tao.
-- Trigger của Mirror đưa các mã này vào Queue nên C360 tự cập nhật ở phút sau.
CREATE OR REPLACE PROCEDURE DHUB.MIRROR_NAP_BU (p_toi_da IN NUMBER DEFAULT 1000, p_cho_giay IN NUMBER DEFAULT 60) AS
    v_lan_1  SYS.ODCIVARCHAR2LIST;
    v_ma     SYS.ODCIVARCHAR2LIST;
    v_so_dong NUMBER;
BEGIN
    SELECT DISTINCT MA_CD BULK COLLECT INTO v_lan_1
    FROM   DHUB.V_RECON_KHAC_MIRROR
    FETCH  FIRST p_toi_da + 1 ROWS ONLY;
    IF v_lan_1.COUNT > p_toi_da THEN
        RAISE_APPLICATION_ERROR(-20001, 'Lech hon ' || p_toi_da || ' ma: kiem CDC, chay lai DAG c360_khoi_tao');
    END IF;
    IF v_lan_1.COUNT > 0 THEN
        DBMS_SESSION.SLEEP(p_cho_giay);
    END IF;

    SELECT DISTINCT MA_CD BULK COLLECT INTO v_ma
    FROM   DHUB.V_RECON_KHAC_MIRROR
    WHERE  MA_CD IN (SELECT COLUMN_VALUE FROM TABLE(v_lan_1));

    FORALL i IN 1 .. v_ma.COUNT
        DELETE FROM DHUB.MIR_VSS_HO_GD_NHANKHAU WHERE MA_CD = v_ma(i);
    INSERT INTO DHUB.MIR_VSS_HO_GD_NHANKHAU
          (MA_CD, MA_HO_GD, HO_TEN, GIOI_TINH, NGAY_SINH, SO_CMTND, PHONE_NUMBER, MA_TINH, MA_XA,
           QUOC_TICH, IS_ALIVE, CREATED_DATE, MODIFY_DATE, TYPEID, MA_TINH_KS, MA_XA_KS, ID, MA_CD_OLD,
           TRANG_THAI_DUYET, DM_DAN_TOC_ID, MA_TINH_LH, MA_XA_LH, SO_CCCD)
    SELECT MA_CD, NVL(MA_HO_GD, '-'), HO_TEN, GIOI_TINH, NGAY_SINH, SO_CMTND, PHONE_NUMBER, MA_TINH, MA_XA,
           QUOC_TICH, IS_ALIVE, CREATED_DATE, MODIFY_DATE, TYPEID, MA_TINH_KS, MA_XA_KS, ID, MA_CD_OLD,
           TRANG_THAI_DUYET, DM_DAN_TOC_ID, MA_TINH_LH, MA_XA_LH, SO_CCCD
    FROM   VSS.VSS_HO_GD_NHANKHAU
    WHERE  MA_CD IN (SELECT COLUMN_VALUE FROM TABLE(v_ma));
    v_so_dong := SQL%ROWCOUNT;
    COMMIT;
    DBMS_OUTPUT.PUT_LINE('Nap bu ' || v_ma.COUNT || ' ma, ' || v_so_dong || ' dong');
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        RAISE;
END MIRROR_NAP_BU;
/

SHOW ERRORS PROCEDURE DHUB.MIRROR_NAP_BU

EXIT;
