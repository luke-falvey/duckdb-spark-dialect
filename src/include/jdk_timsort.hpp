/*
 * Copyright (c) 2009, 2013, Oracle and/or its affiliates. All rights reserved.
 * Copyright 2009 Google Inc.  All Rights Reserved.
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS FILE HEADER.
 *
 * This code is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License version 2 only, as
 * published by the Free Software Foundation.  Oracle designates this
 * particular file as subject to the "Classpath" exception as provided
 * by Oracle in the LICENSE file that accompanied this code.
 *
 * This code is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License
 * version 2 for more details (a copy is included in the LICENSE file that
 * accompanied this code).
 *
 * You should have received a copy of the GNU General Public License version
 * 2 along with this work; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA.
 *
 * Please contact Oracle, 500 Oracle Parkway, Redwood Shores, CA 94065 USA
 * or visit www.oracle.com if you need additional information or have any
 * questions.
 */
/*
 * jdk_timsort.hpp is derived from OpenJDK 17's src/java.base/share/classes/java/util/TimSort.java, translated to C++ for
 * the spark_dialect DuckDB extension. It is distributed under the GNU General Public License version 2 with the
 * Classpath exception, as the file it derives from; see third_party/openjdk/LICENSE and THIRD_PARTY_NOTICES.md.
 */

#pragma once

#include "duckdb.hpp"

#include <algorithm>
#include <cstring>
#include <functional>

namespace duckdb {

//! java.util.TimSort over the positions of an array's elements: array_sort(arr, comparator) sorts with
//! java.util.Arrays.sort(Object[], Comparator). compare(i, j) reads the comparator's result for the elements i and j
class JavaTimSort {
public:
	using Compare = std::function<int(int32_t, int32_t)>;

	static void Sort(vector<int32_t> &a, const Compare &c) {
		int lo = 0, hi = int(a.size());
		int n_remaining = hi - lo;
		if (n_remaining < 2) {
			return;
		}
		if (n_remaining < MIN_MERGE) {
			int init_run_len = CountRunAndMakeAscending(a, lo, hi, c);
			BinarySort(a, lo, hi, lo + init_run_len, c);
			return;
		}
		JavaTimSort ts(a, c);
		int min_run = MinRunLength(n_remaining);
		do {
			int run_len = CountRunAndMakeAscending(a, lo, hi, c);
			if (run_len < min_run) {
				int force = n_remaining <= min_run ? n_remaining : min_run;
				BinarySort(a, lo, lo + force, lo + run_len, c);
				run_len = force;
			}
			ts.PushRun(lo, run_len);
			ts.MergeCollapse();
			lo += run_len;
			n_remaining -= run_len;
		} while (n_remaining != 0);
		ts.MergeForceCollapse();
	}

private:
	static constexpr int MIN_MERGE = 32;
	static constexpr int MIN_GALLOP = 7;
	vector<int32_t> &a;
	const Compare &c;
	int min_gallop = MIN_GALLOP;
	vector<int32_t> tmp;
	vector<int> run_base, run_len;
	int stack_size = 0;

	JavaTimSort(vector<int32_t> &a_p, const Compare &c_p) : a(a_p), c(c_p) {
		run_base.resize(a.size() + 1);
		run_len.resize(a.size() + 1);
	}

	//! System.arraycopy (overlapping ranges copy as if through a temporary)
	static void ArrayCopy(const vector<int32_t> &src, int src_pos, vector<int32_t> &dst, int dst_pos, int length) {
		if (length <= 0) {
			return;
		}
		memmove(dst.data() + dst_pos, src.data() + src_pos, sizeof(int32_t) * idx_t(length));
	}

	static void BinarySort(vector<int32_t> &a, int lo, int hi, int start, const Compare &c) {
		if (start == lo) {
			start++;
		}
		for (; start < hi; start++) {
			auto pivot = a[start];
			int left = lo;
			int right = start;
			while (left < right) {
				int mid = int((unsigned(left) + unsigned(right)) >> 1);
				if (c(pivot, a[mid]) < 0) {
					right = mid;
				} else {
					left = mid + 1;
				}
			}
			ArrayCopy(a, left, a, left + 1, start - left);
			a[left] = pivot;
		}
	}

	static int CountRunAndMakeAscending(vector<int32_t> &a, int lo, int hi, const Compare &c) {
		int run_hi = lo + 1;
		if (run_hi == hi) {
			return 1;
		}
		if (c(a[run_hi++], a[lo]) < 0) {
			while (run_hi < hi && c(a[run_hi], a[run_hi - 1]) < 0) {
				run_hi++;
			}
			std::reverse(a.begin() + lo, a.begin() + run_hi);
		} else {
			while (run_hi < hi && c(a[run_hi], a[run_hi - 1]) >= 0) {
				run_hi++;
			}
		}
		return run_hi - lo;
	}

	static int MinRunLength(int n) {
		int r = 0;
		while (n >= MIN_MERGE) {
			r |= (n & 1);
			n >>= 1;
		}
		return n + r;
	}

	void PushRun(int base, int len) {
		run_base[stack_size] = base;
		run_len[stack_size] = len;
		stack_size++;
	}

	void MergeCollapse() {
		while (stack_size > 1) {
			int n = stack_size - 2;
			if ((n > 0 && run_len[n - 1] <= run_len[n] + run_len[n + 1]) ||
			    (n > 1 && run_len[n - 2] <= run_len[n] + run_len[n - 1])) {
				if (run_len[n - 1] < run_len[n + 1]) {
					n--;
				}
			} else if (n < 0 || run_len[n] > run_len[n + 1]) {
				break;
			}
			MergeAt(n);
		}
	}

	void MergeForceCollapse() {
		while (stack_size > 1) {
			int n = stack_size - 2;
			if (n > 0 && run_len[n - 1] < run_len[n + 1]) {
				n--;
			}
			MergeAt(n);
		}
	}

	void MergeAt(int i) {
		int base1 = run_base[i];
		int len1 = run_len[i];
		int base2 = run_base[i + 1];
		int len2 = run_len[i + 1];
		run_len[i] = len1 + len2;
		if (i == stack_size - 3) {
			run_base[i + 1] = run_base[i + 2];
			run_len[i + 1] = run_len[i + 2];
		}
		stack_size--;
		int k = GallopRight(a[base2], a, base1, len1, 0, c);
		base1 += k;
		len1 -= k;
		if (len1 == 0) {
			return;
		}
		len2 = GallopLeft(a[base1 + len1 - 1], a, base2, len2, len2 - 1, c);
		if (len2 == 0) {
			return;
		}
		if (len1 <= len2) {
			MergeLo(base1, len1, base2, len2);
		} else {
			MergeHi(base1, len1, base2, len2);
		}
	}

	static int GallopLeft(int32_t key, const vector<int32_t> &a, int base, int len, int hint, const Compare &c) {
		int last_ofs = 0;
		int ofs = 1;
		if (c(key, a[base + hint]) > 0) {
			int max_ofs = len - hint;
			while (ofs < max_ofs && c(key, a[base + hint + ofs]) > 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			last_ofs += hint;
			ofs += hint;
		} else {
			int max_ofs = hint + 1;
			while (ofs < max_ofs && c(key, a[base + hint - ofs]) <= 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			int t = last_ofs;
			last_ofs = hint - ofs;
			ofs = hint - t;
		}
		last_ofs++;
		while (last_ofs < ofs) {
			int m = last_ofs + int(unsigned(ofs - last_ofs) >> 1);
			if (c(key, a[base + m]) > 0) {
				last_ofs = m + 1;
			} else {
				ofs = m;
			}
		}
		return ofs;
	}

	static int GallopRight(int32_t key, const vector<int32_t> &a, int base, int len, int hint, const Compare &c) {
		int ofs = 1;
		int last_ofs = 0;
		if (c(key, a[base + hint]) < 0) {
			int max_ofs = hint + 1;
			while (ofs < max_ofs && c(key, a[base + hint - ofs]) < 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			int t = last_ofs;
			last_ofs = hint - ofs;
			ofs = hint - t;
		} else {
			int max_ofs = len - hint;
			while (ofs < max_ofs && c(key, a[base + hint + ofs]) >= 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			last_ofs += hint;
			ofs += hint;
		}
		last_ofs++;
		while (last_ofs < ofs) {
			int m = last_ofs + int(unsigned(ofs - last_ofs) >> 1);
			if (c(key, a[base + m]) < 0) {
				ofs = m;
			} else {
				last_ofs = m + 1;
			}
		}
		return ofs;
	}

	[[noreturn]] static void ContractViolated() {
		throw InvalidInputException("java.lang.IllegalArgumentException: Comparison method violates its general contract!");
	}

	void MergeLo(int base1, int len1, int base2, int len2) {
		tmp.assign(a.begin() + base1, a.begin() + base1 + len1);
		int cursor1 = 0;
		int cursor2 = base2;
		int dest = base1;
		a[dest++] = a[cursor2++];
		if (--len2 == 0) {
			ArrayCopy(tmp, cursor1, a, dest, len1);
			return;
		}
		if (len1 == 1) {
			ArrayCopy(a, cursor2, a, dest, len2);
			a[dest + len2] = tmp[cursor1];
			return;
		}
		int mg = min_gallop;
		while (true) {
			int count1 = 0;
			int count2 = 0;
			bool done = false;
			do {
				if (c(a[cursor2], tmp[cursor1]) < 0) {
					a[dest++] = a[cursor2++];
					count2++;
					count1 = 0;
					if (--len2 == 0) {
						done = true;
						break;
					}
				} else {
					a[dest++] = tmp[cursor1++];
					count1++;
					count2 = 0;
					if (--len1 == 1) {
						done = true;
						break;
					}
				}
			} while ((count1 | count2) < mg);
			if (done) {
				break;
			}
			do {
				count1 = GallopRight(a[cursor2], tmp, cursor1, len1, 0, c);
				if (count1 != 0) {
					ArrayCopy(tmp, cursor1, a, dest, count1);
					dest += count1;
					cursor1 += count1;
					len1 -= count1;
					if (len1 <= 1) {
						done = true;
						break;
					}
				}
				a[dest++] = a[cursor2++];
				if (--len2 == 0) {
					done = true;
					break;
				}
				count2 = GallopLeft(tmp[cursor1], a, cursor2, len2, 0, c);
				if (count2 != 0) {
					ArrayCopy(a, cursor2, a, dest, count2);
					dest += count2;
					cursor2 += count2;
					len2 -= count2;
					if (len2 == 0) {
						done = true;
						break;
					}
				}
				a[dest++] = tmp[cursor1++];
				if (--len1 == 1) {
					done = true;
					break;
				}
				mg--;
			} while ((count1 >= MIN_GALLOP) | (count2 >= MIN_GALLOP));
			if (done) {
				break;
			}
			if (mg < 0) {
				mg = 0;
			}
			mg += 2;
		}
		min_gallop = mg < 1 ? 1 : mg;
		if (len1 == 1) {
			ArrayCopy(a, cursor2, a, dest, len2);
			a[dest + len2] = tmp[cursor1];
		} else if (len1 == 0) {
			ContractViolated();
		} else {
			ArrayCopy(tmp, cursor1, a, dest, len1);
		}
	}

	void MergeHi(int base1, int len1, int base2, int len2) {
		tmp.assign(a.begin() + base2, a.begin() + base2 + len2);
		int tmp_base = 0;
		int cursor1 = base1 + len1 - 1;
		int cursor2 = tmp_base + len2 - 1;
		int dest = base2 + len2 - 1;
		a[dest--] = a[cursor1--];
		if (--len1 == 0) {
			ArrayCopy(tmp, tmp_base, a, dest - (len2 - 1), len2);
			return;
		}
		if (len2 == 1) {
			dest -= len1;
			cursor1 -= len1;
			ArrayCopy(a, cursor1 + 1, a, dest + 1, len1);
			a[dest] = tmp[cursor2];
			return;
		}
		int mg = min_gallop;
		while (true) {
			int count1 = 0;
			int count2 = 0;
			bool done = false;
			do {
				if (c(tmp[cursor2], a[cursor1]) < 0) {
					a[dest--] = a[cursor1--];
					count1++;
					count2 = 0;
					if (--len1 == 0) {
						done = true;
						break;
					}
				} else {
					a[dest--] = tmp[cursor2--];
					count2++;
					count1 = 0;
					if (--len2 == 1) {
						done = true;
						break;
					}
				}
			} while ((count1 | count2) < mg);
			if (done) {
				break;
			}
			do {
				count1 = len1 - GallopRight(tmp[cursor2], a, base1, len1, len1 - 1, c);
				if (count1 != 0) {
					dest -= count1;
					cursor1 -= count1;
					len1 -= count1;
					ArrayCopy(a, cursor1 + 1, a, dest + 1, count1);
					if (len1 == 0) {
						done = true;
						break;
					}
				}
				a[dest--] = tmp[cursor2--];
				if (--len2 == 1) {
					done = true;
					break;
				}
				count2 = len2 - GallopLeft(a[cursor1], tmp, tmp_base, len2, len2 - 1, c);
				if (count2 != 0) {
					dest -= count2;
					cursor2 -= count2;
					len2 -= count2;
					ArrayCopy(tmp, cursor2 + 1, a, dest + 1, count2);
					if (len2 <= 1) {
						done = true;
						break;
					}
				}
				a[dest--] = a[cursor1--];
				if (--len1 == 0) {
					done = true;
					break;
				}
				mg--;
			} while ((count1 >= MIN_GALLOP) | (count2 >= MIN_GALLOP));
			if (done) {
				break;
			}
			if (mg < 0) {
				mg = 0;
			}
			mg += 2;
		}
		min_gallop = mg < 1 ? 1 : mg;
		if (len2 == 1) {
			dest -= len1;
			cursor1 -= len1;
			ArrayCopy(a, cursor1 + 1, a, dest + 1, len1);
			a[dest] = tmp[cursor2];
		} else if (len2 == 0) {
			ContractViolated();
		} else {
			ArrayCopy(tmp, tmp_base, a, dest - (len2 - 1), len2);
		}
	}
};

} // namespace duckdb
