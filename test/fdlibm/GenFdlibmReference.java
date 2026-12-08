// Writes fdlibm_reference.txt: inputs and the java.lang.Math / StrictMath results (raw bits, hex) that Spark 3.5 gets from
// fdlibm on Java 17 (Math.atan ... hypot delegate to StrictMath; Spark calls StrictMath.exp / log / log10 / pow itself). Regenerate with Java 17: javac GenFdlibmReference.java && java GenFdlibmReference > fdlibm_reference.txt
import java.util.Random;

public class GenFdlibmReference {
	static String h(double d) {
		return Long.toHexString(Double.doubleToRawLongBits(d));
	}

	public static void main(String[] args) {
		Random r = new Random(20261208);
		double[] special = {0.0, -0.0, 1.0, -1.0, 0.5, -0.5, 2.0, 1e-300, -1e-300, 1e300, Double.MIN_VALUE, Double.MAX_VALUE,
		                    Double.MIN_NORMAL, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 709.78, -745.1,
		                    22.0, 0.4375, 2.4375, 1.1875, 0.6875, 1e-9, 3.7252902984e-09, 0.34657359027997264, 1.0397207708399179};
		StringBuilder sb = new StringBuilder();
		int n = 3000;
		for (int i = 0; i < n + special.length * special.length; i++) {
			double x, y;
			if (i >= n) {
				int k = i - n;
				x = special[k / special.length];
				y = special[k % special.length];
			} else if (i % 4 == 0) {
				x = Double.longBitsToDouble(r.nextLong());
				y = Double.longBitsToDouble(r.nextLong());
			} else if (i % 4 == 1) {
				x = (r.nextDouble() - 0.5) * Math.pow(10, r.nextInt(40) - 20);
				y = (r.nextDouble() - 0.5) * Math.pow(10, r.nextInt(40) - 20);
			} else if (i % 4 == 2) {
				x = r.nextDouble() * 2 - 1;
				y = r.nextDouble() * 60 - 30;
			} else {
				x = r.nextDouble() * 60 - 30;
				y = r.nextDouble() * 2 - 1;
			}
			double[] v = {Math.atan(x), Math.atan2(x, y), Math.asin(x), Math.acos(x), Math.sinh(x), Math.cosh(x), Math.tanh(x),
			              Math.expm1(x), Math.log1p(x), Math.hypot(x, y),
			              StrictMath.exp(x), StrictMath.log(x), StrictMath.log10(x), StrictMath.pow(x, y)};
			sb.append(h(x)).append(' ').append(h(y));
			for (double d : v) {
				sb.append(' ').append(h(d));
			}
			sb.append('\n');
		}
		System.out.print(sb);
	}
}
