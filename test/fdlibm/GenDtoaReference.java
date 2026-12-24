// Writes dtoa_reference.txt: raw bits (hex) and Java 17's Double.toString / Float.toString of each value.
// Regenerate with Java 17: javac GenDtoaReference.java && java GenDtoaReference > dtoa_reference.txt
import java.util.Random;

public class GenDtoaReference {
	public static void main(String[] args) {
		Random r = new Random(4511638);
		StringBuilder sb = new StringBuilder();
		double[] special = {9.2233720368547451E18, 2e23, 1e23, 1.9917348683727206e17, 4.9E-324, Double.MAX_VALUE,
		                    Double.MIN_NORMAL, 0.1, 1e7, 1e-3, 9.999999999999999e-4, 123456789012345680.0};
		for (double d : special) {
			sb.append("d ").append(Long.toHexString(Double.doubleToRawLongBits(d))).append(' ').append(Double.toString(d)).append('\n');
		}
		for (int i = 0; i < 6000; i++) {
			double d;
			switch (i % 3) {
			case 0: d = Double.longBitsToDouble(r.nextLong()); break;
			case 1: d = (r.nextDouble() - 0.5) * Math.pow(10, r.nextInt(40) - 20); break;
			default: d = (double) (r.nextLong() >>> r.nextInt(64)); break;
			}
			if (Double.isNaN(d) || Double.isInfinite(d) || d == 0) continue;
			sb.append("d ").append(Long.toHexString(Double.doubleToRawLongBits(d))).append(' ').append(Double.toString(d)).append('\n');
			float f = Float.intBitsToFloat(r.nextInt());
			if (!Float.isNaN(f) && !Float.isInfinite(f) && f != 0) {
				sb.append("f ").append(Long.toHexString(Double.doubleToRawLongBits((double) f))).append(' ').append(Float.toString(f)).append('\n');
			}
		}
		System.out.print(sb);
	}
}
