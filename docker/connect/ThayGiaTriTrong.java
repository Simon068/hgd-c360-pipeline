package hgd;

import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.util.Properties;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * Bộ chuyển giá trị cho Debezium Source: cột chuỗi để trống thì gửi một giá trị thay (cấu hình ở vss-source.json).
 *
 * MA_HO_GD nằm trong khóa (MA_CD, MA_HO_GD) nhưng nguồn cho để trống. Sink tìm dòng cũ bằng phép so sánh =,
 * mà NULL = NULL không đúng: sửa dòng đó thì Sink thêm dòng thứ hai, vướng Unique Index và dừng cả luồng.
 * Debezium dùng bộ chuyển này cho cả khóa lẫn nội dung sự kiện. Full Load thay cùng giá trị (jobs/full_load.py).
 */
public class ThayGiaTriTrong implements CustomConverter<SchemaBuilder, RelationalColumn> {
    private String cot;
    private String giaTri;

    @Override
    public void configure(Properties props) {
        cot = props.getProperty("cot");
        giaTri = props.getProperty("gia_tri");
        if (cot == null || giaTri == null) {
            throw new IllegalArgumentException("ThayGiaTriTrong: thieu cau hinh cot / gia_tri");
        }
    }

    @Override
    public void converterFor(RelationalColumn column, ConverterRegistration<SchemaBuilder> registration) {
        if (cot.equalsIgnoreCase(column.name())) {
            registration.register(SchemaBuilder.string(), x -> x == null ? giaTri : x.toString());
        }
    }
}
